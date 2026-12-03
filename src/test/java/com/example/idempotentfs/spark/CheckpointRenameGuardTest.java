// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileAlreadyExistsException;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.spark.sql.execution.streaming.CheckpointFileManager.CancellableFSDataOutputStream;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Cooperating writers coordinate at close on the mount, not at stream creation or per JVM. */
public class CheckpointRenameGuardTest {
  // Known SHA-256 of UTF-8 "batch-7". A new process/operator can locate an orphan by name alone.
  private static final String MARKER = ".checkpoint-rename-"
      + "d29bc2541ef841f5644739e691dabbd6e4238c5e2cee9d819378f8418f65af61.lock";

  @Rule public final TemporaryFolder temp = TemporaryFolder.builder().assureDeletion().build();

  private Path dest() {
    return temp.getRoot().toPath().resolve("batch-7");
  }

  private Path marker() {
    return temp.getRoot().toPath().resolve(MARKER);
  }

  private void assertBusy(IOException error) {
    assertFalse("busy is not a committed checkpoint", error instanceof FileAlreadyExistsException);
    assertTrue("missing reservation path: " + error, error.getMessage().contains(MARKER));
    assertTrue("missing exclusive-create cause: " + error,
        error.getCause() instanceof java.nio.file.FileAlreadyExistsException);
  }

  @Test
  public void externalStaleMarkerIsNeverReapedEvenIfTheDestinationExists() throws Exception {
    Files.writeString(dest(), "committed");
    Files.writeString(marker(), "do not remove or truncate");
    Files.setLastModifiedTime(marker(), FileTime.fromMillis(1));
    IdempotentRenameCheckpointFileManager fm = manager(GatedRawLocalFileSystem.class);
    for (boolean overwrite : new boolean[] {false, true}) {
      CancellableFSDataOutputStream out = stage(fm, dest(), overwrite, 2);
      assertBusy(assertThrows(IOException.class, out::close));
      assertEquals("committed", Files.readString(dest()));
      assertEquals("do not remove or truncate", Files.readString(marker()));
    }
  }

  @Test
  public void repeatedCloseCannotUnlinkASubsequentOwnersMarker() throws Exception {
    CheckpointRenameGuard first = CheckpointRenameGuard.acquire(dest());
    first.close();
    try (CheckpointRenameGuard next = CheckpointRenameGuard.acquire(dest())) {
      first.close();
      assertBusy(assertThrows(IOException.class, () -> CheckpointRenameGuard.acquire(dest())));
    }
    assertFalse(Files.exists(marker()));
  }

  @Test
  public void anExternallyRemovedMarkerIsConfirmedAsReleasedNotReportedAsAFailedWrite() throws Exception {
    CheckpointRenameGuard first = CheckpointRenameGuard.acquire(dest());
    Files.delete(marker()); // Model the name already absent when first.close() tries to unlink it.
    first.close(); // The name is free, so the write must not be reported as failed.
    assertEquals("the private claim must not be left behind", 0, claims().size());
    try (CheckpointRenameGuard next = CheckpointRenameGuard.acquire(dest())) {
      first.close(); // Retrying the unlink here would silently break next's ownership.
      assertBusy(assertThrows(IOException.class, () -> CheckpointRenameGuard.acquire(dest())));
    }
  }

  /** A lost LINK reply answers EEXIST although this writer already owns the reservation. */
  @Test
  public void aLostLinkReplyIsRecognizedAsThisWritersOwnReservation() throws Exception {
    LosingMount mount = new LosingMount();
    mount.loseLinkReply = true;
    try (CheckpointRenameGuard guard = CheckpointRenameGuard.acquire(dest(), mount)) {
      assertEquals(1, mount.lostLinkReplies);
      assertTrue("the reservation must be held", Files.isRegularFile(marker()));
      assertBusy(assertThrows(IOException.class, () -> CheckpointRenameGuard.acquire(dest())));
    }
    assertFalse("a confirmed owner must still release its marker", Files.exists(marker()));
    assertEquals(0, claims().size());
  }

  /** A lost UNLINK reply answers ENOENT although the reservation was actually released. */
  @Test
  public void aLostUnlinkReplyOnReleaseIsConfirmedInsteadOfFailingTheWrite() throws Exception {
    LosingMount mount = new LosingMount();
    CheckpointRenameGuard guard = CheckpointRenameGuard.acquire(dest(), mount);
    mount.loseUnlinkReply = true;
    guard.close(); // The data was already published; this must not turn into a write failure.
    assertEquals(1, mount.lostUnlinkReplies);
    assertFalse(Files.exists(marker()));
    assertEquals(0, claims().size());
    try (CheckpointRenameGuard next = CheckpointRenameGuard.acquire(dest())) {
      assertTrue("the freed name must be reusable", Files.isRegularFile(marker()));
    }
  }

  /** Both faults at once: the acquire and the release of one reservation each lose their reply. */
  @Test
  public void aReservationSurvivesLosingBothItsLinkAndUnlinkReplies() throws Exception {
    LosingMount mount = new LosingMount();
    mount.loseLinkReply = true;
    mount.loseUnlinkReply = true;
    CheckpointRenameGuard guard = CheckpointRenameGuard.acquire(dest(), mount);
    guard.close();
    assertEquals(1, mount.lostLinkReplies);
    assertEquals(1, mount.lostUnlinkReplies);
    assertFalse(Files.exists(marker()));
    assertEquals(0, claims().size());
  }

  /** Recovery needs evidence: with no readable inode an ambiguous release must still fail. */
  @Test
  public void withoutInodeEvidenceAnAmbiguousReleaseIsStillReported() throws Exception {
    LosingMount mount = new LosingMount();
    mount.hideInodes = true;
    CheckpointRenameGuard guard = CheckpointRenameGuard.acquire(dest(), mount);
    mount.loseUnlinkReply = true;
    IOException error = assertThrows(IOException.class, guard::close);
    assertTrue("must not claim a confirmed release: " + error,
        error.getMessage().contains("Cannot confirm release"));
  }

  /** A marker that still resolves to this writer's own claim was not released. */
  @Test
  public void aFailedReleaseThatLeavesOurOwnClaimLinkedIsReported() throws Exception {
    LosingMount mount = new LosingMount();
    mount.refuseUnlink = true;
    CheckpointRenameGuard guard = CheckpointRenameGuard.acquire(dest(), mount);
    IOException error = assertThrows(IOException.class, guard::close);
    assertTrue("must report the marker as still held: " + error,
        error.getMessage().contains("still held by this writer's claim"));
    assertTrue(Files.isRegularFile(marker()));
  }

  /** Another writer's live reservation must never be mistaken for a lost reply of our own. */
  @Test
  public void anotherWritersClaimIsBusyNotAConfirmedReservation() throws Exception {
    try (CheckpointRenameGuard other = CheckpointRenameGuard.acquire(dest())) {
      LosingMount mount = new LosingMount();
      IOException error = assertThrows(IOException.class, () -> CheckpointRenameGuard.acquire(dest(), mount));
      assertBusy(error);
      assertTrue("must name the competing claim: " + error,
          error.getMessage().contains("another writer's claim"));
      assertEquals("a refused acquire must not leave a claim behind", 1, claims().size());
    }
  }

  @Test
  public void missingParentIsAnIoFailureNotContention() {
    Path dst = temp.getRoot().toPath().resolve("missing").resolve("batch-7");
    IOException error = assertThrows(IOException.class, () -> CheckpointRenameGuard.acquire(dst));
    assertTrue("cause must identify the actual I/O failure",
        error.getCause() instanceof NoSuchFileException);
    assertFalse(Files.exists(dst.getParent()));
  }

  /** A writer killed between creating its claim and linking it must not block the destination. */
  @Test
  public void aStrayClaimFromAKilledWriterDoesNotBlockLaterWriters() throws Exception {
    Path stray = temp.getRoot().toPath()
        .resolve(".checkpoint-rename-deadbeef.11111111-2222-3333-4444-555555555555.claim");
    Files.createFile(stray);
    try (CheckpointRenameGuard guard = CheckpointRenameGuard.acquire(dest())) {
      assertTrue("the reservation must still be obtainable", Files.isRegularFile(marker()));
    }
    assertFalse("a released reservation must not survive", Files.exists(marker()));
    assertEquals("only the stray claim may remain", List.of(stray.getFileName().toString()), claims());
    try (CheckpointRenameGuard again = CheckpointRenameGuard.acquire(dest())) {
      assertTrue("the destination must stay reusable", Files.isRegularFile(marker()));
    }
  }

  /** An unrelated writer's live claim must never be mistaken for ours when the link fails. */
  @Test
  public void aForeignClaimWithADifferentInodeIsNotAcceptedAsOurReservation() throws Exception {
    LosingMount mount = new LosingMount();
    mount.refuseLink = true;
    Files.createFile(marker()); // some other entry already occupies the shared name
    IOException error = assertThrows(IOException.class, () -> CheckpointRenameGuard.acquire(dest(), mount));
    assertTrue("must not claim ownership of a foreign inode: " + error,
        error.getMessage().contains("Cannot establish checkpoint reservation"));
    assertEquals("a refused acquire must not leave a claim behind", 0, claims().size());
  }


  // ---- dead-owner takeover -------------------------------------------------------------------

  private static final CheckpointRenameGuard.Owner QUERY_A =
      new CheckpointRenameGuard.Owner("query-a", "run-1", "host-a", 11);
  private static final CheckpointRenameGuard.Owner QUERY_A_RESTARTED =
      new CheckpointRenameGuard.Owner("query-a", "run-2", "host-b", 22);
  private static final CheckpointRenameGuard.Owner QUERY_B =
      new CheckpointRenameGuard.Owner("query-b", "run-9", "host-a", 33);

  private void assertRefused(IOException error, String reason) {
    assertBusy(error);
    assertTrue("expected reason '" + reason + "' in: " + error.getMessage(), error.getMessage().contains(reason));
  }

  /** A paused writer of the same query keeps its reservation: liveness, not identity, decides. */
  @Test
  public void aLiveOwnerOfTheSameQueryIsNeverTakenOver() throws Exception {
    try (CheckpointRenameGuard live = CheckpointRenameGuard.acquire(dest(), QUERY_A)) {
      assertRefused(assertThrows(IOException.class, () -> CheckpointRenameGuard.acquire(dest(), QUERY_A_RESTARTED)),
          "its owner is alive");
      assertRefused(assertThrows(IOException.class, () -> CheckpointRenameGuard.acquire(dest(), QUERY_A)),
          "its owner is alive");
      assertTrue(Files.isRegularFile(marker()));
    }
    assertFalse(Files.exists(marker()));
  }

  @Test
  public void anotherQuerysReservationIsRespectedEvenWhenItsOwnerIsDead() throws Exception {
    killedOwner(QUERY_B);
    assertRefused(assertThrows(IOException.class, () -> CheckpointRenameGuard.acquire(dest(), QUERY_A)),
        "belongs to query query-b");
    assertTrue("the dead owner's pair must stay for the operator", Files.isRegularFile(marker()));
    assertEquals(1, claims().size());
  }

  @Test
  public void anAnonymousWriterNeitherTakesOverNorIsTakenOver() throws Exception {
    killedOwner(QUERY_A);
    assertRefused(assertThrows(IOException.class, () -> CheckpointRenameGuard.acquire(dest())),
        "no query identity");
    cleanDirectory();
    killedOwner(CheckpointRenameGuard.Owner.ANONYMOUS);
    assertRefused(assertThrows(IOException.class, () -> CheckpointRenameGuard.acquire(dest(), QUERY_A)),
        "carries no identity");
  }

  /** The pre-identity format: an empty claim. Nothing may be inferred from it. */
  @Test
  public void anEmptyLegacyClaimIsNeverTakenOver() throws Exception {
    Path legacy = temp.getRoot().toPath()
        .resolve(MARKER.replace(".lock", ".00000000-0000-0000-0000-000000000000.claim"));
    Files.createFile(legacy);
    Files.createLink(marker(), legacy);
    assertRefused(assertThrows(IOException.class, () -> CheckpointRenameGuard.acquire(dest(), QUERY_A)),
        "carries no identity");
    assertTrue(Files.isRegularFile(marker()));
  }

  @Test
  public void aClaimWhoseOwnerCouldNotLockIsNeverTakenOver() throws Exception {
    LosingMount mount = new LosingMount();
    mount.refuseLocks = true; // the dead owner ran on a mount without working locks
    killedOwner(QUERY_A, mount);
    assertRefused(assertThrows(IOException.class, () -> CheckpointRenameGuard.acquire(dest(), QUERY_A_RESTARTED)),
        "recorded no lock");
    assertTrue(Files.isRegularFile(marker()));
  }

  /** The restart case: a dead run of the same query is taken over, and only then. */
  @Test
  public void aDeadOwnerOfTheSameQueryIsTakenOverByItsRestart() throws Exception {
    Path deadClaim = killedOwner(QUERY_A);
    long deadInode = (Long) Files.getAttribute(marker(), "unix:ino");
    try (CheckpointRenameGuard taker = CheckpointRenameGuard.acquire(dest(), QUERY_A_RESTARTED)) {
      assertTrue(Files.isRegularFile(marker()));
      assertFalse("the dead owner's claim must be removed", Files.exists(deadClaim));
      assertTrue("the marker must now be the taker's own inode",
          deadInode != (Long) Files.getAttribute(marker(), "unix:ino"));
      assertEquals(1, claims().size());
      // While the taker holds it, a further restart is a live contender again.
      assertRefused(assertThrows(IOException.class, () -> CheckpointRenameGuard.acquire(dest(), QUERY_A)),
          "its owner is alive");
    }
    assertFalse(Files.exists(marker()));
    assertEquals(0, claims().size());
  }

  /** Taking over a dead owner must not disturb the real recovery path: a lost LINK reply afterwards. */
  @Test
  public void takeoverComposesWithALostLinkReply() throws Exception {
    killedOwner(QUERY_A);
    LosingMount mount = new LosingMount();
    mount.loseLinkReply = true; // the retry after takeover loses its reply
    try (CheckpointRenameGuard taker = CheckpointRenameGuard.acquire(dest(), mount, QUERY_A_RESTARTED)) {
      assertEquals(1, mount.lostLinkReplies);
      assertTrue(Files.isRegularFile(marker()));
    }
    assertFalse(Files.exists(marker()));
    assertEquals(0, claims().size());
  }

  /** Two restarts racing for one dead owner: exactly one wins, the other sees a live owner. */
  @Test
  public void concurrentTakeoversAreSerializedByTheDeadOwnersLock() throws Exception {
    killedOwner(QUERY_A);
    ExecutorService pool = Executors.newFixedThreadPool(4);
    try {
      List<Future<Object>> results = new java.util.ArrayList<>();
      CountDownLatch go = new CountDownLatch(1);
      for (int i = 0; i < 4; i++) {
        results.add(pool.submit(() -> {
          go.await();
          try {
            return CheckpointRenameGuard.acquire(dest(), QUERY_A_RESTARTED);
          } catch (IOException e) {
            return e;
          }
        }));
      }
      go.countDown();
      int winners = 0;
      for (Future<Object> f : results) {
        Object r = f.get(30, SECONDS);
        if (r instanceof CheckpointRenameGuard g) {
          winners++;
          assertTrue(Files.isRegularFile(marker()));
          g.close();
        } else {
          assertBusy((IOException) r);
        }
      }
      assertEquals("exactly one taker may win", 1, winners);
    } finally {
      pool.shutdownNow();
    }
    assertFalse(Files.exists(marker()));
    assertEquals(0, claims().size());
  }

  /**
   * A real dead process, not a simulation: a child JVM acquires with QUERY_A and is killed while
   * holding the reservation. Its fcntl lock dies with it; a same-query writer here takes over.
   */
  @Test
  public void aReservationOrphanedByAKilledProcessIsTakenOverByTheSameQuery() throws Exception {
    Process child = new ProcessBuilder(System.getProperty("java.home") + "/bin/java",
        "-cp", System.getProperty("java.class.path"), HoldAndWait.class.getName(), dest().toString())
        .redirectErrorStream(true).start();
    try (var out = new java.io.BufferedReader(new java.io.InputStreamReader(child.getInputStream()))) {
      String line;
      while ((line = out.readLine()) != null && !line.equals("HELD")) { }
      assertEquals("child did not reach HELD", "HELD", line);
      assertTrue(Files.isRegularFile(marker()));
      // Still alive: it must be refused by the lock, not by identity.
      assertRefused(assertThrows(IOException.class, () -> CheckpointRenameGuard.acquire(dest(), QUERY_A_RESTARTED)),
          "its owner is alive");
      child.destroyForcibly();
    }
    assertTrue(child.waitFor(30, SECONDS));
    assertTrue("the killed child must leave its pair behind", Files.isRegularFile(marker()));
    assertEquals(1, claims().size());
    try (CheckpointRenameGuard taker = CheckpointRenameGuard.acquire(dest(), QUERY_A_RESTARTED)) {
      assertEquals("the dead child's claim is gone, only the taker's remains", 1, claims().size());
    }
    assertFalse(Files.exists(marker()));
    assertEquals(0, claims().size());
  }

  public static final class HoldAndWait {
    public static void main(String[] args) throws Exception {
      CheckpointRenameGuard held = CheckpointRenameGuard.acquire(Path.of(args[0]), QUERY_A);
      System.out.println("HELD");
      System.out.flush();
      Thread.sleep(60_000); // the parent kills us long before this
      held.close();
    }
  }

  /**
   * POSIX drops every fcntl lock a process holds on a file as soon as that process closes
   * <em>any</em> descriptor for it. A contender inside the owner's own JVM (another attempt of the
   * same task, say) must therefore never open the owner's claim: doing so would leave a live
   * reservation looking dead to every other process, which would then take it over.
   */
  @Test
  public void contentionInsideTheOwnersProcessDoesNotMakeItLookDeadToOtherProcesses() throws Exception {
    try (CheckpointRenameGuard live = CheckpointRenameGuard.acquire(dest(), QUERY_A)) {
      long ownersInode = (Long) Files.getAttribute(marker(), "unix:ino");
      assertRefused(assertThrows(IOException.class, () -> CheckpointRenameGuard.acquire(dest(), QUERY_A_RESTARTED)),
          "its owner is alive");
      String seen = inAnotherProcess(ContendAsRestart.class, dest());
      assertTrue("another process must still see the owner alive, but: " + seen,
          seen.startsWith("REFUSED") && seen.contains("its owner is alive"));
      assertEquals("the live owner's reservation must be untouched",
          ownersInode, (long) (Long) Files.getAttribute(marker(), "unix:ino"));
      assertEquals(1, claims().size());
    }
    assertFalse(Files.exists(marker()));
    assertEquals(0, claims().size());
  }

  /** The same rule for the lock a taker holds on a dead owner's claim while it takes over. */
  @Test
  public void aLockHeldByThisProcessIsNeverReopenedByIt() throws Exception {
    Path file = temp.newFile("locked").toPath();
    CheckpointRenameGuard.Mount mount = new CheckpointRenameGuard.Mount();
    try (CheckpointRenameGuard.Mount.ClaimLock held = mount.tryLock(file)) {
      assertTrue(held != null);
      assertTrue("a second attempt in this process must report it held", mount.tryLock(file) == null);
      assertEquals("HELD", inAnotherProcess(ProbeLock.class, file));
    }
    assertEquals("FREE", inAnotherProcess(ProbeLock.class, file));
    try (CheckpointRenameGuard.Mount.ClaimLock again = mount.tryLock(file)) {
      assertTrue("a released lock must be lockable again in this process", again != null);
    }
  }

  private static String inAnotherProcess(Class<?> main, Path argument) throws Exception {
    Process child = new ProcessBuilder(System.getProperty("java.home") + "/bin/java",
        "-cp", System.getProperty("java.class.path"), main.getName(), argument.toString())
        .redirectErrorStream(true).start();
    String result = null;
    try (var out = new java.io.BufferedReader(new java.io.InputStreamReader(child.getInputStream()))) {
      String line;
      while ((line = out.readLine()) != null) {
        if (line.startsWith("RESULT ")) result = line.substring("RESULT ".length());
      }
    }
    assertTrue(child.waitFor(60, SECONDS));
    assertTrue("child printed no result", result != null);
    return result;
  }

  public static final class ContendAsRestart {
    public static void main(String[] args) throws Exception {
      try (CheckpointRenameGuard taken = CheckpointRenameGuard.acquire(Path.of(args[0]), QUERY_A_RESTARTED)) {
        System.out.println("RESULT TOOK OVER A RESERVATION");
      } catch (IOException e) {
        System.out.println("RESULT REFUSED " + e.getMessage());
      }
    }
  }

  public static final class ProbeLock {
    public static void main(String[] args) throws Exception {
      try (var channel = java.nio.channels.FileChannel.open(Path.of(args[0]), java.nio.file.StandardOpenOption.WRITE)) {
        System.out.println("RESULT " + (channel.tryLock() == null ? "HELD" : "FREE"));
      }
    }
  }

  /** Leaves exactly what a writer killed between link and release leaves: linked marker, unlocked claim. */
  private Path killedOwner(CheckpointRenameGuard.Owner owner) throws IOException {
    return killedOwner(owner, new CheckpointRenameGuard.Mount());
  }

  private Path killedOwner(CheckpointRenameGuard.Owner owner, CheckpointRenameGuard.Mount mount) throws IOException {
    dropLockWithoutClosing(CheckpointRenameGuard.acquire(dest(), mount, owner));
    List<String> left = claims();
    assertEquals(1, left.size());
    return temp.getRoot().toPath().resolve(left.get(0));
  }

  /** Drops the lock the way a dead process, or an expired NFSv4 lease, does: close() never runs. */
  private static void dropLockWithoutClosing(CheckpointRenameGuard guard) throws IOException {
    try {
      var lock = CheckpointRenameGuard.class.getDeclaredField("lock");
      lock.setAccessible(true);
      java.io.Closeable held = (java.io.Closeable) lock.get(guard);
      if (held != null) held.close();
    } catch (ReflectiveOperationException e) {
      throw new AssertionError(e);
    }
  }

  /**
   * NFSv3 locks can be local to one client (nolock, local_lock), and nothing is known about an
   * unrecognized filesystem. A free lock proves nothing there, so none is recorded and none is trusted.
   */
  @Test
  public void locksAreOnlyTrustedWhereEveryClientSharesThem() throws Exception {
    for (String type : new String[] {"nfs", "cifs", "fuse", "lustre"}) {
      LosingMount mount = new LosingMount();
      mount.fileSystemType = type;
      Path claim = killedOwner(QUERY_A, mount);
      assertTrue(type + ": " + Files.readString(claim), Files.readString(claim).contains("lock=none\n"));
      assertRefused(assertThrows(IOException.class,
          () -> CheckpointRenameGuard.acquire(dest(), mount, QUERY_A_RESTARTED)), "recorded no lock");
      assertTrue(Files.isRegularFile(marker()));
      cleanDirectory();
    }
    // A claim that was locked is still not taken over through a mount whose locks are not trusted.
    killedOwner(QUERY_A);
    LosingMount untrusted = new LosingMount();
    untrusted.fileSystemType = "nfs";
    assertRefused(assertThrows(IOException.class,
        () -> CheckpointRenameGuard.acquire(dest(), untrusted, QUERY_A_RESTARTED)), "liveness cannot be decided");
    assertTrue(Files.isRegularFile(marker()));
    cleanDirectory();
    // NFSv4 locks are server state shared by every client.
    LosingMount v4 = new LosingMount();
    v4.fileSystemType = "nfs4";
    Path claim = killedOwner(QUERY_A, v4);
    assertTrue(Files.readString(claim).contains("lock=fcntl\n"));
    try (CheckpointRenameGuard taker = CheckpointRenameGuard.acquire(dest(), v4, QUERY_A_RESTARTED)) {
      assertTrue(Files.isRegularFile(marker()));
    }
    assertFalse(Files.exists(marker()));
  }

  /**
   * A writer can lose its lock while it is still running: the server expires the lease of a client
   * it cannot reach, and a restart then takes over. When the first writer comes back it must not
   * remove the restart's marker, and must not report its write as an ordinary success.
   */
  @Test
  public void aWriterWhoseReservationWasTakenOverFailsAndLeavesTheNewOwnersMarker() throws Exception {
    CheckpointRenameGuard cutOff = CheckpointRenameGuard.acquire(dest(), QUERY_A);
    dropLockWithoutClosing(cutOff);
    try (CheckpointRenameGuard restart = CheckpointRenameGuard.acquire(dest(), QUERY_A_RESTARTED)) {
      long restartsInode = (Long) Files.getAttribute(marker(), "unix:ino");
      IOException error = assertThrows(IOException.class, cutOff::close);
      assertTrue(error.getMessage(), error.getMessage().contains("was taken over by another writer"));
      assertEquals("the new owner's marker must survive",
          restartsInode, (long) (Long) Files.getAttribute(marker(), "unix:ino"));
      assertEquals(1, claims().size());
    }
    assertFalse(Files.exists(marker()));
    assertEquals(0, claims().size());
  }

  private void cleanDirectory() throws IOException {
    try (var entries = Files.list(temp.getRoot().toPath())) {
      for (Path p : entries.collect(Collectors.toList())) Files.delete(p);
    }
  }

  private static final class LosingMount extends CheckpointRenameGuard.Mount {
    private boolean loseLinkReply;
    private boolean loseUnlinkReply;
    private boolean refuseUnlink;
    private boolean refuseLink;
    private boolean refuseLocks;
    private boolean hideInodes;
    private String fileSystemType; // null: whatever the test directory really is
    private int lostLinkReplies;
    private int lostUnlinkReplies;

    @Override
    String fileSystemType(Path file) {
      return fileSystemType != null ? fileSystemType : super.fileSystemType(file);
    }

    @Override
    CheckpointRenameGuard.Mount.ClaimLock tryLock(Path file) throws IOException {
      if (refuseLocks) throw new IOException("simulated mount without advisory locks");
      return super.tryLock(file);
    }

    @Override
    void createLink(Path link, Path existing) throws IOException {
      if (refuseLink) {
        throw new IOException("simulated link failure that did not take effect");
      }
      super.createLink(link, existing);
      if (loseLinkReply) {
        loseLinkReply = false;
        lostLinkReplies++;
        // What the retransmission sees once the server has already created the link.
        throw new java.nio.file.FileAlreadyExistsException(link.toString());
      }
    }

    @Override
    void delete(Path file) throws IOException {
      if (refuseUnlink && file.getFileName().toString().endsWith(".lock")) {
        throw new IOException("simulated unlink failure that did not take effect");
      }
      super.delete(file);
      if (loseUnlinkReply && file.getFileName().toString().endsWith(".lock")) {
        loseUnlinkReply = false;
        lostUnlinkReplies++;
        throw new NoSuchFileException(file.toString());
      }
    }

    @Override
    Long inodeOf(Path file) {
      return hideInodes ? null : super.inodeOf(file);
    }
  }

  private List<String> claims() throws IOException {
    try (var entries = Files.list(temp.getRoot().toPath())) {
      return entries.map(p -> p.getFileName().toString())
          .filter(n -> n.endsWith(".claim")).sorted().collect(Collectors.toList());
    }
  }

  /** Only the first manager uses the gate; even a broken reservation can't deadlock both closes. */
  public static class GatedRawLocalFileSystem extends RawLocalFileSystem {
    private final CountDownLatch beforeRename = new CountDownLatch(1);
    private final CountDownLatch proceed = new CountDownLatch(1);
    private String pauseAt;
    private boolean loseDataReply;

    @Override
    public boolean rename(org.apache.hadoop.fs.Path src, org.apache.hadoop.fs.Path dst)
        throws IOException {
      if (dst.getName().equals(pauseAt)) {
        beforeRename.countDown();
        try {
          if (!proceed.await(30, SECONDS)) throw new AssertionError("test did not release rename");
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new AssertionError("interrupted while waiting to rename", e);
        }
      }
      boolean applied = super.rename(src, dst);
      if (applied && loseDataReply && src.getName().endsWith(".tmp")) {
        throw new IOException("simulated lost data rename reply");
      }
      return applied;
    }
  }

  public static class GatedLocalFileSystem extends LocalFileSystem {
    public GatedLocalFileSystem() {
      super(new GatedRawLocalFileSystem());
    }
  }

  private IdempotentRenameCheckpointFileManager manager(Class<? extends FileSystem> fsClass) {
    Configuration conf = new Configuration(false);
    conf.setClass("fs.file.impl", fsClass, FileSystem.class);
    conf.setBoolean("fs.file.impl.disable.cache", true);
    return new IdempotentRenameCheckpointFileManager(hadoopPath(dest()), conf);
  }

  private static org.apache.hadoop.fs.Path hadoopPath(Path path) {
    return new org.apache.hadoop.fs.Path(path.toUri());
  }

  private static CancellableFSDataOutputStream stage(IdempotentRenameCheckpointFileManager fm,
      Path path, boolean overwrite, int value) throws IOException {
    CancellableFSDataOutputStream out = fm.createAtomic(hadoopPath(path), overwrite);
    out.write(value);
    return out;
  }

  @Test
  public void overlappingNonOverwriteClosesCannotBothPublish() throws Exception {
    assertOverlappingCloses(false, false);
  }

  @Test
  public void overlappingOverwriteClosesCannotBothPublish() throws Exception {
    assertOverlappingCloses(true, false);
  }

  @Test
  public void dataIsVisibleButStillReservedDuringLostReplyChecksumRepair() throws Exception {
    assertOverlappingCloses(false, true);
  }

  private void assertOverlappingCloses(boolean overwrite, boolean pauseRepair) throws Exception {
    Class<? extends FileSystem> fsClass = pauseRepair
        ? GatedLocalFileSystem.class : GatedRawLocalFileSystem.class;
    IdempotentRenameCheckpointFileManager first = manager(fsClass);
    IdempotentRenameCheckpointFileManager second = manager(fsClass);
    GatedRawLocalFileSystem gate = (GatedRawLocalFileSystem) (pauseRepair
        ? ((LocalFileSystem) first.fs()).getRawFileSystem() : first.fs());
    Path path = dest();
    if (overwrite) Files.write(path, new byte[] {0});
    CancellableFSDataOutputStream winner = stage(first, path, overwrite, 1);
    CancellableFSDataOutputStream contender = stage(second, path, overwrite, 2);
    Path sibling = path.resolveSibling("batch-8");

    Path checksum = path.resolveSibling(".batch-7.crc");
    gate.loseDataReply = pauseRepair;
    gate.pauseAt = (pauseRepair ? checksum : path).getFileName().toString();
    ExecutorService worker = Executors.newSingleThreadExecutor();
    try {
      Future<?> close = worker.submit(() -> {
        winner.close();
        return null;
      });
      assertTrue("first close never reached the raw rename", gate.beforeRename.await(10, SECONDS));
      // Both streams already have private bytes. Run the second *close* before the first raw
      // rename (or, in the repair case, between publication of the winner's data and checksum).
      assertBusy(assertThrows(IOException.class, contender::close));
      if (pauseRepair) {
        assertArrayEquals(new byte[] {1}, Files.readAllBytes(path));
        assertFalse("repair is still pending", Files.exists(checksum));
      } else if (overwrite) {
        assertArrayEquals(new byte[] {0}, Files.readAllBytes(path));
      } else {
        assertFalse(Files.exists(path));
      }
      stage(second, sibling, false, 3).close(); // no directory-wide lock
      assertArrayEquals(new byte[] {3}, Files.readAllBytes(sibling));
      assertTrue("loser unlinked the winner's marker", Files.isRegularFile(marker()));

      gate.proceed.countDown();
      close.get(10, SECONDS);
      if (pauseRepair) assertTrue("winner did not publish checksum", Files.isRegularFile(checksum));
      try (var reader = second.open(hadoopPath(path))) {
        assertArrayEquals(new byte[] {1}, reader.readAllBytes()); // Hadoop verifies the CRC when enabled
      }
      assertFalse("successful close leaked its marker", Files.exists(marker()));

      CancellableFSDataOutputStream retry = stage(second, path, false, 4);
      assertThrows(FileAlreadyExistsException.class, retry::close); // now it really is committed
      assertArrayEquals(new byte[] {1}, Files.readAllBytes(path));
      assertFalse("ordinary collision leaked its newly acquired marker", Files.exists(marker()));
    } finally {
      gate.proceed.countDown();
      worker.shutdownNow();
      assertTrue("rename worker did not stop", worker.awaitTermination(10, SECONDS));
    }
  }
}

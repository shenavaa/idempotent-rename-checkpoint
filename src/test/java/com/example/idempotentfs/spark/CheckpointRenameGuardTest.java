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


  private static final class LosingMount extends CheckpointRenameGuard.Mount {
    private boolean loseLinkReply;
    private boolean loseUnlinkReply;
    private boolean refuseUnlink;
    private boolean refuseLink;
    private boolean hideInodes;
    private int lostLinkReplies;
    private int lostUnlinkReplies;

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

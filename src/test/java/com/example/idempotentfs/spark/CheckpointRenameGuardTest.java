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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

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
  public void anUnconfirmedReleaseIsReportedAndNeverRetried() throws Exception {
    CheckpointRenameGuard first = CheckpointRenameGuard.acquire(dest());
    Files.delete(marker()); // Model the name already absent when first.close() tries to unlink it.
    IOException error = assertThrows(IOException.class, first::close);
    assertTrue(error.getCause() instanceof NoSuchFileException);
    try (CheckpointRenameGuard next = CheckpointRenameGuard.acquire(dest())) {
      first.close(); // Retrying the unlink here would silently break next's ownership.
      assertBusy(assertThrows(IOException.class, () -> CheckpointRenameGuard.acquire(dest())));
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

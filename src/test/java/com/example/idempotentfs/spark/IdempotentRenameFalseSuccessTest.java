// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import static com.example.idempotentfs.spark.IdempotentRenameCheckpointFileManager.recoveredAfterRefreshCount;
import static com.example.idempotentfs.spark.IdempotentRenameCheckpointFileManager.recoveredRenameCount;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;

import com.example.idempotentfs.spark.LostReplyFileSystem.Mode;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.ChecksumFileSystem;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileAlreadyExistsException;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.execution.streaming.CheckpointFileManager.CancellableFSDataOutputStream;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Exercise Spark's actual close(), including its handling of FileAlreadyExistsException. */
public class IdempotentRenameFalseSuccessTest {
  private static final byte[] OLD = "old checkpoint".getBytes(StandardCharsets.UTF_8);
  private static final byte[] NEW = "new checkpoint".getBytes(StandardCharsets.UTF_8);

  @Rule public TemporaryFolder folder = new TemporaryFolder();
  private final Configuration conf = new Configuration();
  private Path dst;
  private IdempotentRenameCheckpointFileManager fm;
  private String hiddenUntilRefresh;
  private boolean refreshed;
  private long recoveredBefore;
  private long afterRefreshBefore;

  @Before
  public void setUp() {
    LostReplyFileSystem.reset(false);
    conf.set("fs.lostreply.impl", LostReplyFileSystem.class.getName());
    conf.set("fs.lostreplycrc.impl", LostReplyChecksumFileSystem.class.getName());
    conf.setBoolean("fs.lostreply.impl.disable.cache", true);
    conf.setBoolean("fs.lostreplycrc.impl.disable.cache", true);
    useFileSystem("lostreplycrc");
    recoveredBefore = recoveredRenameCount();
    afterRefreshBefore = recoveredAfterRefreshCount();
  }

  @After
  public void disarm() {
    LostReplyFileSystem.reset(false);
  }

  private void useFileSystem(String scheme) {
    Path dir = new Path(scheme + "://" + folder.getRoot().getAbsolutePath());
    dst = new Path(dir, "checkpoint");
    fm = new IdempotentRenameCheckpointFileManager(dir, conf) {
      @Override
      Long inodeOf(Path p) {
        return p.getName().equals(hiddenUntilRefresh) && !refreshed ? null : super.inodeOf(p);
      }

      @Override
      void refreshDirectory(Path parent, String name) {
        super.refreshDirectory(parent, name);
        if (name.equals(hiddenUntilRefresh)) {
          refreshed = true;
        }
      }
    };
  }

  /** All faults are armed after this returns, so only close (not create/write) is under test. */
  private CancellableFSDataOutputStream stage(Path path, byte[] data) throws IOException {
    CancellableFSDataOutputStream out = fm.createAtomic(path, true);
    out.write(data);
    return out;
  }

  private static java.nio.file.Path local(Path p) {
    return java.nio.file.Path.of(p.toUri().getPath());
  }

  private java.nio.file.Path checksum(Path p) {
    return local(((ChecksumFileSystem) fm.fs()).getChecksumFile(p));
  }

  private byte[] seedOldCheckpoint() throws IOException {
    stage(dst, OLD).close();
    return Files.readAllBytes(checksum(dst));
  }

  private void assertReadable(byte[] expected) throws IOException {
    try (FSDataInputStream in = fm.open(dst)) {
      assertArrayEquals(expected, in.readAllBytes());
    }
  }

  private void assertCounterDeltas(int recovered, int afterRefresh) {
    assertEquals("reported recoveries", recovered, recoveredRenameCount() - recoveredBefore);
    assertEquals("reported recoveries after refresh", afterRefresh,
        recoveredAfterRefreshCount() - afterRefreshBefore);
  }

  @Test
  public void falseUnappliedOverwriteDoesNotSucceedJustBecauseDestinationExists() throws Exception {
    byte[] oldCrc = seedOldCheckpoint();
    CancellableFSDataOutputStream out = stage(dst, NEW);
    LostReplyFileSystem.reset(true, Mode.FALSE_NOT_APPLIED);
    assertThrows(IOException.class, out::close);
    // Once through the checksum layer and once directly: a filesystem that declines to replace an
    // existing file is asked again one layer down, and a genuine refusal there still fails.
    assertEquals(2, LostReplyFileSystem.injected.get());
    assertReadable(OLD);
    assertArrayEquals(oldCrc, Files.readAllBytes(checksum(dst)));
    assertCounterDeltas(0, 0);
  }

  @Test
  public void unappliedAlreadyExistsEscapesSparkOverwriteCloseWithOriginalCause() throws Exception {
    byte[] oldCrc = seedOldCheckpoint();
    CancellableFSDataOutputStream out = stage(dst, NEW);
    FileAlreadyExistsException original = new FileAlreadyExistsException("destination still there");
    LostReplyFileSystem.reset(true, Mode.FAIL_NOT_APPLIED);
    LostReplyFileSystem.unappliedException = original;
    IOException failure = assertThrows(IOException.class, out::close);
    assertFalse(failure instanceof FileAlreadyExistsException);
    assertSame(original, failure.getCause());
    assertEquals(1, LostReplyFileSystem.injected.get());
    assertReadable(OLD);
    assertArrayEquals(oldCrc, Files.readAllBytes(checksum(dst)));
    assertCounterDeltas(0, 0);
  }

  @Test
  public void unappliedFalseFromChecksumRepairFailsClose() throws Exception {
    assertFailedRepair(Mode.FALSE_NOT_APPLIED);
  }

  @Test
  public void unappliedIOExceptionFromChecksumRepairFailsClose() throws Exception {
    assertFailedRepair(Mode.FAIL_NOT_APPLIED);
  }

  private void assertFailedRepair(Mode crcFailure) throws IOException {
    byte[] oldCrc = seedOldCheckpoint();
    CancellableFSDataOutputStream out = stage(dst, NEW);
    // Require a directory refresh to confirm the applied data rename. Neither counter may
    // advance for that partial recovery: the subsequent checksum repair genuinely fails.
    hiddenUntilRefresh = dst.getName();
    LostReplyFileSystem.reset(true, Mode.THROW);
    LostReplyFileSystem.checksumMode = crcFailure;
    assertThrows(IOException.class, out::close);
    assertEquals("data rename and checksum repair", 2, LostReplyFileSystem.injected.get());
    assertTrue("data required a refresh", refreshed);
    assertArrayEquals(NEW, Files.readAllBytes(local(dst)));
    assertArrayEquals("old checksum must not be discarded", oldCrc, Files.readAllBytes(checksum(dst)));
    assertCounterDeltas(0, 0);
  }

  @Test
  public void appliedChecksumRepairWithFalseReplySucceedsOnce() throws Exception {
    assertSuccessfulRepair(Mode.RETURN_FALSE);
  }

  @Test
  public void appliedChecksumRepairWithIOExceptionReplySucceedsOnce() throws Exception {
    assertSuccessfulRepair(Mode.THROW);
  }

  private void assertSuccessfulRepair(Mode crcReply) throws IOException {
    byte[] oldCrc = seedOldCheckpoint();
    Path reference = new Path(dst.getParent(), "reference");
    stage(reference, NEW).close();
    byte[] newCrc = Files.readAllBytes(checksum(reference));
    assertFalse("test payloads need different checksums", Arrays.equals(oldCrc, newCrc));

    CancellableFSDataOutputStream out = stage(dst, NEW);
    LostReplyFileSystem.reset(true, Mode.THROW);
    LostReplyFileSystem.checksumMode = crcReply;
    out.close();
    assertEquals("data rename and checksum repair", 2, LostReplyFileSystem.injected.get());
    assertArrayEquals(newCrc, Files.readAllBytes(checksum(dst)));
    assertReadable(NEW); // Use Hadoop: a raw read would also succeed with a stale checksum.
    assertCounterDeltas(1, 0);
  }

  @Test
  public void vanishedTempChecksumDoesNotAuthorizeDeletingOldChecksum() throws Exception {
    byte[] oldCrc = seedOldCheckpoint();
    CancellableFSDataOutputStream out = stage(dst, NEW);
    String[] tempChecksums = folder.getRoot().list((dir, name) -> name.endsWith(".tmp.crc"));
    assertEquals("one private checksum for the staged write", 1, tempChecksums.length);
    java.nio.file.Path tempCrc = folder.getRoot().toPath().resolve(tempChecksums[0]);
    LostReplyFileSystem.reset(true, Mode.THROW);
    // The manager observed the source CRC before rename, but can no longer find its inode at
    // either name afterwards. This is not the same as writing a file *without* a checksum.
    LostReplyFileSystem.afterAppliedRename = () -> {
      try {
        Files.delete(tempCrc);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    };
    assertThrows(IOException.class, out::close);
    assertEquals(1, LostReplyFileSystem.injected.get());
    assertFalse(Files.exists(tempCrc));
    assertArrayEquals(NEW, Files.readAllBytes(local(dst)));
    assertArrayEquals("never delete the unproven sidecar", oldCrc, Files.readAllBytes(checksum(dst)));
    assertCounterDeltas(0, 0);
  }

  @Test
  public void runtimeExceptionAfterAppliedRenamePropagatesUnchanged() throws Exception {
    IllegalStateException bug = new IllegalStateException("rename programming error");
    assertPropagatesAfterApply(bug, () -> { throw bug; });
  }

  @Test
  public void assertionErrorAfterAppliedRenamePropagatesUnchanged() throws Exception {
    AssertionError bug = new AssertionError("broken rename invariant");
    assertPropagatesAfterApply(bug, () -> { throw bug; });
  }

  private void assertPropagatesAfterApply(Throwable bug, Runnable fault) throws IOException {
    useFileSystem("lostreply");
    stage(dst, OLD).close();
    CancellableFSDataOutputStream out = stage(dst, NEW);
    LostReplyFileSystem.reset(true);
    LostReplyFileSystem.afterAppliedRename = fault;
    assertSame(bug, assertThrows(bug.getClass(), out::close));
    assertEquals(1, LostReplyFileSystem.injected.get());
    assertReadable(NEW);
    assertCounterDeltas(0, 0);
  }
}

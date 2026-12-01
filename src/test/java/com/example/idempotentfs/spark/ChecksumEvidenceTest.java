// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.nio.file.Files;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.ChecksumFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.execution.streaming.CheckpointFileManager.CancellableFSDataOutputStream;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** The absence of a checksum and a checksum whose inode we cannot read are different cases. */
public class ChecksumEvidenceTest {
  @Rule public final TemporaryFolder temp = new TemporaryFolder();

  @After
  public void disarm() {
    LostReplyFileSystem.reset(false);
  }

  private IdempotentRenameCheckpointFileManager manager(Path dst, boolean hideCrcInode) {
    Configuration conf = new Configuration();
    conf.set("fs.lostreplycrc.impl", LostReplyChecksumFileSystem.class.getName());
    conf.setBoolean("fs.lostreplycrc.impl.disable.cache", true);
    return new IdempotentRenameCheckpointFileManager(dst, conf) {
      @Override Long inodeOf(Path p) {
        return hideCrcInode && p.getName().endsWith(".tmp.crc") ? null : super.inodeOf(p);
      }
    };
  }

  private Path destination() {
    return new Path("lostreplycrc", null, temp.getRoot().toPath().resolve("state").toString());
  }

  private static void write(IdempotentRenameCheckpointFileManager fm, Path dst, int value) throws IOException {
    CancellableFSDataOutputStream out = fm.createAtomic(dst, true);
    out.writeInt(value);
    out.close();
  }

  @Test
  public void unreadableTempChecksumDoesNotAuthorizeDeletingTheOldChecksum() throws Exception {
    Path dst = destination();
    IdempotentRenameCheckpointFileManager fm = manager(dst, true);
    java.nio.file.Path sidecar = temp.getRoot().toPath().resolve(".state.crc");
    write(fm, dst, 11);
    byte[] previous = Files.readAllBytes(sidecar);
    long before = IdempotentRenameCheckpointFileManager.recoveredRenameCount();
    LostReplyFileSystem.reset(true);
    assertThrows(IOException.class, () -> write(fm, dst, 22));
    assertTrue(LostReplyFileSystem.injected.get() > 0);
    assertArrayEquals(previous, Files.readAllBytes(sidecar));
    assertEquals(before, IdempotentRenameCheckpointFileManager.recoveredRenameCount());
  }

  @Test
  public void checksumsDisabledForNewWriteRemovesVerifiedStaleSidecar() throws Exception {
    Path dst = destination();
    IdempotentRenameCheckpointFileManager fm = manager(dst, false);
    java.nio.file.Path sidecar = temp.getRoot().toPath().resolve(".state.crc");
    write(fm, dst, 33);
    assertTrue(Files.isRegularFile(sidecar));
    ((ChecksumFileSystem) fm.fs()).setWriteChecksum(false);
    long before = IdempotentRenameCheckpointFileManager.recoveredRenameCount();
    LostReplyFileSystem.reset(true);
    write(fm, dst, 44);
    assertFalse(Files.exists(sidecar));
    assertEquals(before + 1, IdempotentRenameCheckpointFileManager.recoveredRenameCount());
    try (java.io.DataInputStream in = fm.open(dst)) {
      assertEquals(44, in.readInt());
    }
  }

  @Test
  public void unchecksummedRecoveryDoesNotDeleteAChecksumDirectory() throws Exception {
    Path dst = destination();
    IdempotentRenameCheckpointFileManager fm = manager(dst, false);
    ((ChecksumFileSystem) fm.fs()).setWriteChecksum(false);
    java.nio.file.Path sidecar = temp.getRoot().toPath().resolve(".state.crc");
    Files.createDirectory(sidecar);
    Files.createFile(sidecar.resolve("unrelated"));
    long before = IdempotentRenameCheckpointFileManager.recoveredRenameCount();
    LostReplyFileSystem.reset(true);
    assertThrows(IOException.class, () -> write(fm, dst, 55));
    assertTrue(Files.isRegularFile(sidecar.resolve("unrelated")));
    assertEquals(before, IdempotentRenameCheckpointFileManager.recoveredRenameCount());
  }
}

// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.ChecksumFileSystem;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileAlreadyExistsException;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.execution.streaming.CheckpointFileManager.CancellableFSDataOutputStream;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Spark distributions built with Hive resolve {@code file://} to Hive's ProxyLocalFileSystem, whose
 * rename returns false whenever the destination is an existing file. A state store commit that is
 * retried after its executor died overwrites the file the dead attempt already published, so the
 * manager must replace the file itself instead of failing that task on every retry.
 */
public class OverwriteThroughDecliningFileSystemTest {

  /** The same rename as org.apache.hadoop.hive.ql.io.ProxyLocalFileSystem in hive-exec 2.3.9. */
  public static class DecliningLocalFileSystem extends LocalFileSystem {
    static final AtomicInteger declined = new AtomicInteger();

    @Override
    public boolean rename(Path src, Path dst) throws IOException {
      if (super.isFile(dst)) {
        declined.incrementAndGet();
        return false;
      }
      return super.rename(src, dst);
    }
  }

  @Rule public final TemporaryFolder temp = TemporaryFolder.builder().assureDeletion().build();

  private Path dst;
  private long recoveredBefore;

  @Before
  public void setUp() {
    DecliningLocalFileSystem.declined.set(0);
    dst = new Path("file://" + temp.getRoot().getAbsolutePath(), "20.delta");
    recoveredBefore = IdempotentRenameCheckpointFileManager.recoveredRenameCount();
  }

  private IdempotentRenameCheckpointFileManager declining() {
    Configuration conf = new Configuration(false);
    conf.setClass("fs.file.impl", DecliningLocalFileSystem.class, FileSystem.class);
    conf.setBoolean("fs.file.impl.disable.cache", true);
    return new IdempotentRenameCheckpointFileManager(dst.getParent(), conf);
  }

  private static void write(IdempotentRenameCheckpointFileManager fm, Path path, boolean overwrite, String text)
      throws IOException {
    CancellableFSDataOutputStream out = fm.createAtomic(path, overwrite);
    out.write(text.getBytes(StandardCharsets.UTF_8));
    out.close();
  }

  /** Through Hadoop, so a stale checksum would fail the read. */
  private static String read(IdempotentRenameCheckpointFileManager fm, Path path) throws IOException {
    try (FSDataInputStream in = fm.open(path)) {
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    }
  }

  private List<String> entries() throws IOException {
    try (var names = Files.list(temp.getRoot().toPath())) {
      return names.map(p -> p.getFileName().toString()).sorted().collect(Collectors.toList());
    }
  }

  @Test
  public void aRetriedCommitReplacesTheFileItsEarlierAttemptPublished() throws Exception {
    IdempotentRenameCheckpointFileManager fm = declining();
    write(fm, dst, true, "first attempt");
    write(fm, dst, true, "second attempt");
    write(fm, dst, true, "third attempt");
    assertEquals("the filesystem declined both replacements", 2, DecliningLocalFileSystem.declined.get());
    assertEquals("third attempt", read(fm, dst));
    assertEquals("no temp file, checksum or reservation may be left behind",
        List.of(".20.delta.crc", "20.delta"), entries());
    assertEquals("an ordinary overwrite is not a recovered rename",
        recoveredBefore, IdempotentRenameCheckpointFileManager.recoveredRenameCount());
  }

  @Test
  public void withoutOverwriteAnExistingFileIsStillACollision() throws Exception {
    IdempotentRenameCheckpointFileManager fm = declining();
    write(fm, dst, true, "committed");
    assertThrows(FileAlreadyExistsException.class, () -> write(fm, dst, false, "late writer"));
    assertEquals("committed", read(fm, dst));
    assertEquals("the declining rename must not even be reached", 0, DecliningLocalFileSystem.declined.get());
  }

  @Test
  public void aReplacementWrittenWithoutChecksumRemovesTheOldSidecar() throws Exception {
    IdempotentRenameCheckpointFileManager fm = declining();
    write(fm, dst, true, "with checksum");
    assertTrue(Files.isRegularFile(temp.getRoot().toPath().resolve(".20.delta.crc")));
    ((ChecksumFileSystem) fm.fs()).setWriteChecksum(false);
    write(fm, dst, true, "without checksum");
    assertFalse("a stale sidecar would fail every later read",
        Files.exists(temp.getRoot().toPath().resolve(".20.delta.crc")));
    assertEquals("without checksum", read(fm, dst));
  }

  /**
   * Whatever class this classpath resolves file:// to. With the Spark distribution's jars that is
   * Hive's ProxyLocalFileSystem itself; with this project's test classpath, Hadoop's own.
   */
  @Test
  public void onTheDefaultFileSchemeARetriedCommitReplacesTheFile() throws Exception {
    IdempotentRenameCheckpointFileManager fm =
        new IdempotentRenameCheckpointFileManager(dst.getParent(), new Configuration());
    write(fm, dst, true, "first attempt");
    write(fm, dst, true, "second attempt");
    assertEquals("second attempt on " + fm.fs().getClass().getName(), "second attempt", read(fm, dst));
    assertEquals(List.of(".20.delta.crc", "20.delta"), entries());
  }
}

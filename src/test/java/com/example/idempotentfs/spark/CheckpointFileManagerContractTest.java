package com.example.idempotentfs.spark;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.execution.streaming.CheckpointFileManager;
import org.apache.spark.sql.execution.streaming.CheckpointFileManager.CancellableFSDataOutputStream;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Port of the behavioural contract in EMR's sql/core CheckpointFileManagerSuite
 * (CheckpointFileManagerTests: "mkdirs, list, createAtomic, open, delete, exists" and
 * "concurrent write should throw FileAlreadyExistsException"). Run against the stock manager and
 * against IdempotentRenameCheckpointFileManager: both must behave the same when no reply is lost.
 */
public abstract class CheckpointFileManagerContractTest {

  protected abstract CheckpointFileManager create(Path path, Configuration conf);

  private File dir;
  private Path base;
  private Configuration conf;

  @Before
  public void setUp() throws IOException {
    dir = Files.createTempDirectory("contract").toFile();
    base = new Path(dir.getAbsolutePath());
    conf = new Configuration();
    // Pin the contract to Hadoop's LocalFileSystem. With hive-exec on the classpath (as in the EMR
    // image) a plain local path resolves to Hive's ProxyLocalFileSystem, whose rename onto an
    // existing file returns false, so stock Spark's overwrite behaves differently there.
    conf.set("fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem");
    conf.setBoolean("fs.file.impl.disable.cache", true);
  }

  @After
  public void tearDown() {
    deleteRecursively(dir);
  }

  private static void writeInt(CancellableFSDataOutputStream out, int v) throws IOException {
    out.writeInt(v);
    out.close();
  }

  private int readInt(CheckpointFileManager fm, Path p) throws IOException {
    try (FSDataInputStream in = fm.open(p)) {
      return in.readInt();
    }
  }

  @Test
  public void mkdirsListCreateAtomicOpenDeleteExists() throws Exception {
    CheckpointFileManager fm = create(base, conf);

    Path subdir = new Path(base, "dir/subdir/subsubdir");
    assertFalse(fm.exists(subdir));
    fm.mkdirs(subdir);
    assertTrue(fm.exists(subdir));
    fm.mkdirs(subdir);

    Path file = new Path(subdir, "file");
    assertFalse(fm.exists(file));
    // cancel() must not leave the final file behind
    CancellableFSDataOutputStream cancelled = fm.createAtomic(file, false);
    cancelled.writeInt(1);
    cancelled.cancel();
    assertFalse(fm.exists(file));

    writeInt(fm.createAtomic(file, false), 2);
    assertTrue(fm.exists(file));
    assertEquals(2, readInt(fm, file));

    // Without overwrite, a second write to an existing file must fail and keep the original content
    assertThrows(IOException.class, () -> writeInt(fm.createAtomic(file, false), 3));
    assertEquals(2, readInt(fm, file));

    Path file2 = new Path(subdir, "file2");
    CancellableFSDataOutputStream cancelled2 = fm.createAtomic(file2, true);
    cancelled2.writeInt(4);
    cancelled2.cancel();
    assertFalse(fm.exists(file2));
    writeInt(fm.createAtomic(file2, true), 5);
    assertEquals(5, readInt(fm, file2));
    // With overwrite, replacing must not throw
    writeInt(fm.createAtomic(file2, true), 6);
    assertEquals(6, readInt(fm, file2));

    // delete, then open fails, and deleting again is a no-op
    fm.open(file2).close();
    fm.delete(file2);
    assertFalse(fm.exists(file2));
    assertThrows(IOException.class, () -> fm.open(file2));
    fm.delete(file2);

    // Spark's stock close() leaves the rejected writer's temp file behind (EMR's suite does not check
    // for it either), so the contract asserted here is only on the final file.
    assertEquals(2, readInt(fm, file));
  }

  @Test
  public void concurrentWriteWithoutOverwriteFailsAndKeepsFirstWriter() throws Exception {
    CheckpointFileManager fm = create(base, conf);
    Path subdir = new Path(base, "dir");
    fm.mkdirs(subdir);
    Path file = new Path(subdir, "file");

    CancellableFSDataOutputStream dos1 = fm.createAtomic(file, false);
    CancellableFSDataOutputStream dos2 = fm.createAtomic(file, false);
    writeInt(dos1, 1); // closes dos1
    dos2.writeInt(2);
    assertThrows(IOException.class, dos2::close);

    assertTrue(fm.exists(file));
    assertEquals(1, readInt(fm, file));
    fm.delete(file);
  }

  private static void deleteRecursively(File f) {
    File[] kids = f.listFiles();
    if (kids != null) {
      for (File k : kids) {
        deleteRecursively(k);
      }
    }
    f.delete();
  }
}

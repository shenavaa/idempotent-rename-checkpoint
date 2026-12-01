// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.StreamingQueryException;
import org.apache.spark.sql.streaming.Trigger;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * End to end: a real Structured Streaming query whose checkpoint lives on a file system that loses
 * the reply of every checkpoint-file rename (see LostReplyFileSystem).
 */
public class StreamingCheckpointLostRenameReplyTest {

  private static final String FM_CONF = "spark.sql.streaming.checkpointFileManagerClass";

  private SparkSession spark;
  private File dir;

  @Before
  public void setUp() throws IOException {
    dir = Files.createTempDirectory(new File("target").getAbsoluteFile().toPath(), "ckpt-e2e").toFile();
    LostReplyFileSystem.reset(false);
  }

  @After
  public void tearDown() {
    LostReplyFileSystem.reset(false);
    if (spark != null) {
      spark.stop();
    }
  }

  private SparkSession session(String fileManagerClass) {
    return SparkSession.builder()
        .master("local[2]")
        .appName("lost-rename-reply")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.hadoop.fs.lostreply.impl", LostReplyFileSystem.class.getName())
        .config(FM_CONF, fileManagerClass)
        .getOrCreate();
  }

  /** Runs a rate -> memory query for a few micro-batches; returns the rows seen, or throws. */
  private long runQuery(String queryName) throws Exception {
    String checkpoint = "lostreply://" + new File(dir, "checkpoint-" + queryName).getAbsolutePath();
    Dataset<Row> in = spark.readStream().format("rate").option("rowsPerSecond", "50").load();
    StreamingQuery q = in.writeStream()
        .format("memory")
        .queryName(queryName)
        .option("checkpointLocation", checkpoint)
        .trigger(Trigger.ProcessingTime(200))
        .start();
    try {
      long deadline = System.currentTimeMillis() + 20_000;
      while (System.currentTimeMillis() < deadline) {
        if (q.exception().isDefined()) {
          throw q.exception().get();
        }
        if (q.lastProgress() != null && q.lastProgress().batchId() >= 3) {
          break;
        }
        Thread.sleep(100);
      }
      if (q.exception().isDefined()) {
        throw q.exception().get();
      }
      assertTrue("query made no progress", q.lastProgress() != null && q.lastProgress().batchId() >= 3);
    } finally {
      try {
        q.stop();
      } catch (Exception ignored) {
        // already failed
      }
    }
    return spark.table(queryName).count();
  }

  @Test
  public void stockFileSystemManagerFailsTheQuery() throws Exception {
    spark = session("org.apache.spark.sql.execution.streaming.FileSystemBasedCheckpointFileManager");
    LostReplyFileSystem.reset(true);
    try {
      runQuery("baseline");
      fail("expected the query to fail when the rename reply is lost");
    } catch (Exception expected) {
      // Depending on which checkpoint file loses its reply first, the failure surfaces either from
      // start() (the .metadata file) or from the running query (offsets/commits).
      assertTrue("unexpected failure: " + expected, causedByLostReply(expected));
      assertTrue("injected=" + LostReplyFileSystem.injected.get(), LostReplyFileSystem.injected.get() > 0);
    }
  }

  private static boolean causedByLostReply(Throwable t) {
    for (Throwable c = t; c != null; c = c.getCause()) {
      if (c instanceof java.io.FileNotFoundException
          || c instanceof org.apache.spark.SparkFileAlreadyExistsException
          || c instanceof StreamingQueryException) {
        return true;
      }
    }
    return false;
  }

  @Test
  public void idempotentRenameManagerKeepsTheQueryRunning() throws Exception {
    spark = session(IdempotentRenameCheckpointFileManager.class.getName());
    LostReplyFileSystem.reset(true);
    long rows = runQuery("fixed");
    assertTrue("rows=" + rows, rows > 0);
    // Several checkpoint files (offsets, commits, metadata) were renamed with a lost reply.
    assertTrue("injected=" + LostReplyFileSystem.injected.get(), LostReplyFileSystem.injected.get() >= 6);
    assertEquals(0, new File(dir, "checkpoint-fixed").exists() ? countTmp(new File(dir, "checkpoint-fixed")) : 0);
  }

  private static int countTmp(File root) {
    int n = 0;
    File[] kids = root.listFiles();
    if (kids == null) {
      return 0;
    }
    for (File f : kids) {
      if (f.isDirectory()) {
        n += countTmp(f);
      } else if (f.getName().endsWith(".tmp")) {
        n++;
      }
    }
    return n;
  }
}

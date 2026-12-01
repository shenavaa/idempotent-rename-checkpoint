// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Arrays;

import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Documents a limit of IdempotentRenameCheckpointFileManager: RDD.checkpoint() (and therefore
 * Dataset.checkpoint()) writes with its own rename in ReliableCheckpointRDD, not through
 * CheckpointFileManager, so the manager cannot help there.
 *
 * <p>ReliableCheckpointRDD already tolerates a rename that returns false when the destination
 * exists. It fails only when the lost reply surfaces as an exception, which is what Hadoop's
 * local file system does (FileUtil.copy fallback, FileNotFoundException). Spark retries the task
 * (spark.task.maxFailures), and the retry writes a new attempt file, so with local[N, maxFailures]
 * the job recovers; with local[N] (no retries) it fails.
 */
public class RddCheckpointLostRenameReplyTest {

  private File dir;
  private SparkSession spark;

  @Before
  public void setUp() throws IOException {
    dir = Files.createTempDirectory(new File("target").getAbsoluteFile().toPath(), "ckpt-rdd").toFile();
    LostReplyFileSystem.reset(false);
  }

  @After
  public void tearDown() {
    LostReplyFileSystem.reset(false);
    if (spark != null) {
      spark.stop();
    }
  }

  private JavaSparkContext context(String master) {
    spark = SparkSession.builder().master(master).appName("rdd-checkpoint-lost-reply")
        .config("spark.ui.enabled", "false")
        .config("spark.hadoop.fs.lostreply.impl", LostReplyFileSystem.class.getName())
        .config("spark.sql.streaming.checkpointFileManagerClass", StreamingFaultHarness.IDEMPOTENT)
        .getOrCreate();
    JavaSparkContext jsc = JavaSparkContext.fromSparkContext(spark.sparkContext());
    jsc.setCheckpointDir("lostreply://" + new File(dir, "rdd").getAbsolutePath());
    return jsc;
  }

  private static long checkpointAndCount(JavaSparkContext jsc) {
    JavaRDD<Integer> rdd = jsc.parallelize(Arrays.asList(1, 2, 3, 4, 5, 6, 7, 8), 2);
    rdd.checkpoint();
    return rdd.count();
  }

  private static void armForRddParts() {
    LostReplyFileSystem.armFor("/part-\\d+$", LostReplyFileSystem.Mode.THROW);
    LostReplyFileSystem.matchAnyRename = true;
  }

  @Test
  public void lostReplyAsExceptionFailsRddCheckpointWithoutTaskRetries() throws Exception {
    JavaSparkContext jsc = context("local[2]");
    armForRddParts();
    try {
      checkpointAndCount(jsc);
      fail("expected the RDD checkpoint to fail: the manager does not cover ReliableCheckpointRDD");
    } catch (Exception expected) {
      assertTrue("injected=" + LostReplyFileSystem.injected.get(), LostReplyFileSystem.injected.get() > 0);
    }
  }

  @Test
  public void lostReplyAsFalseIsAlreadyToleratedBySpark() throws Exception {
    JavaSparkContext jsc = context("local[2]");
    armForRddParts();
    LostReplyFileSystem.mode = LostReplyFileSystem.Mode.RETURN_FALSE;
    assertEquals(8, checkpointAndCount(jsc));
    assertTrue(LostReplyFileSystem.injected.get() > 0);
  }

  @Test
  public void taskRetriesRecoverFromOneLostReplyPerPartition() throws Exception {
    JavaSparkContext jsc = context("local[2,4]");
    armForRddParts();
    // The first rename of each partition file loses its reply; the retried task attempt writes a
    // new attempt file, renames it over the (already complete) final file, and succeeds.
    LostReplyFileSystem.oncePerDestination = true;
    assertEquals(8, checkpointAndCount(jsc));
    assertEquals(2, LostReplyFileSystem.injected.get());
  }
}

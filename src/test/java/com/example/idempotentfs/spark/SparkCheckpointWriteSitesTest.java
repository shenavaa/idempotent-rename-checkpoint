// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.util.Arrays;
import java.util.SortedSet;
import java.util.TreeSet;

import org.junit.Test;

/**
 * Guards the coverage of the other tests. It reads the bytecode of the Spark jars on the class path
 * and lists who writes checkpoint files and who renames files. If a Spark upgrade adds a caller,
 * this test fails: the new place must then get a test in StreamingCheckpointFileKindsTest (if it
 * goes through CheckpointFileManager) or be judged separately (if it renames on its own).
 *
 * <p>The expected callers are for Apache Spark 3.5.1. To test a build that moves the batch
 * output rename, set {@code -Dcheckpoint.test.batchCommitRenameCaller} to its top-level class name.
 */
public class SparkCheckpointWriteSitesTest {

  private static final String[] SPARK_JARS = {
      "org.apache.spark.sql.execution.streaming.CheckpointFileManager", // spark-sql
      "org.apache.spark.SparkContext", // spark-core
      "org.apache.spark.streaming.Checkpoint"}; // spark-streaming, if present

  private static final String[] HADOOP_FS = {
      "org/apache/hadoop/fs/FileSystem", "org/apache/hadoop/fs/FileContext",
      "org/apache/hadoop/fs/FilterFileSystem", "org/apache/hadoop/fs/LocalFileSystem",
      "org/apache/hadoop/fs/RawLocalFileSystem", "org/apache/hadoop/fs/ChecksumFileSystem"};

  private static SortedSet<String> set(String... names) {
    return new TreeSet<>(Arrays.asList(names));
  }

  /** Every class that writes a file with CheckpointFileManager.createAtomic. */
  @Test
  public void createAtomicCallersAreTheKnownCheckpointFileKinds() throws Exception {
    SortedSet<String> expected = set(
        "org.apache.spark.sql.execution.streaming.HDFSMetadataLog", // offsets, commits, sink/source logs
        "org.apache.spark.sql.execution.streaming.StreamMetadata", // metadata
        "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider", // .delta, .snapshot
        "org.apache.spark.sql.execution.streaming.state.RocksDBFileManager", // .zip
        "org.apache.spark.sql.execution.streaming.state.StateSchemaCompatibilityChecker", // schema
        "org.apache.spark.sql.execution.streaming.state.StateStoreChangelogWriter"); // .changelog
    assertEquals(expected, SparkBytecodeScan.callers(SPARK_JARS,
        new String[] {"org/apache/spark/sql/execution/streaming/CheckpointFileManager"}, "createAtomic"));
  }

  /** Only the checkpoint factory's top-level class calls these constructors in the scanned jars. */
  @Test
  public void onlyCheckpointFileManagerCreateInstantiatesTheBuiltInManagers() throws Exception {
    assertEquals(set("org.apache.spark.sql.execution.streaming.CheckpointFileManager"),
        SparkBytecodeScan.callers(SPARK_JARS, new String[] {
            "org/apache/spark/sql/execution/streaming/FileSystemBasedCheckpointFileManager",
            "org/apache/spark/sql/execution/streaming/FileContextBasedCheckpointFileManager"},
            "<init>"));
  }

  /**
   * Direct Hadoop rename callers in the scanned jars. Only the manager call sites can be replaced
   * by configuring a CheckpointFileManager.
   */
  @Test
  public void directRenameCallersAreKnown() throws Exception {
    assertNotNull("spark-core not on the class path", SparkBytecodeScan.jarOf("org.apache.spark.SparkContext"));
    SortedSet<String> expected = set(
        // covered: the managers themselves
        "org.apache.spark.sql.execution.streaming.FileContextBasedCheckpointFileManager",
        "org.apache.spark.sql.execution.streaming.FileSystemBasedCheckpointFileManager",
        // not covered, not checkpoint state: event log for the history server (failure is logged)
        "org.apache.spark.deploy.history.EventLogFileWriter",
        // not covered: RDD.checkpoint() / Dataset.checkpoint() (see RddCheckpointLostRenameReplyTest)
        "org.apache.spark.rdd.ReliableCheckpointRDD",
        // not covered: file source "cleanSource=archive" (failure is logged, file is skipped)
        "org.apache.spark.sql.execution.streaming.FileStreamSource");
    if (SparkBytecodeScan.jarOf("org.apache.spark.streaming.Checkpoint") != null) {
      // not covered: DStream (legacy Spark Streaming) checkpoint; failures are logged and retried
      expected.add("org.apache.spark.streaming.CheckpointWriter");
    }
    // Batch output commit is outside checkpoint state. Expect one distinct caller, not an allowlist.
    String batchCaller = System.getProperty("checkpoint.test.batchCommitRenameCaller",
        "org.apache.spark.internal.io.HadoopMapReduceCommitProtocol");
    assertTrue("batch commit caller duplicates another rename caller: " + batchCaller,
        expected.add(batchCaller));
    assertEquals(expected, SparkBytecodeScan.callers(SPARK_JARS, HADOOP_FS, "rename"));
  }
}

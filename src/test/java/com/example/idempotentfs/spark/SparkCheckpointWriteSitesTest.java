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
 * <p>Lists taken from Spark 3.5.1 (Maven Central) and 3.5.8-amzn-0 (EMR 7.14 image); they differ
 * only in where the batch commit protocol renames.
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

  /** Only CheckpointFileManager.create() picks the manager, so the configured class is always used. */
  @Test
  public void onlyCheckpointFileManagerCreateInstantiatesTheBuiltInManagers() throws Exception {
    assertEquals(set("org.apache.spark.sql.execution.streaming.CheckpointFileManager"),
        SparkBytecodeScan.callers(SPARK_JARS, new String[] {
            "org/apache/spark/sql/execution/streaming/FileSystemBasedCheckpointFileManager",
            "org/apache/spark/sql/execution/streaming/FileContextBasedCheckpointFileManager"},
            "<init>"));
  }

  /**
   * Every class that renames through Hadoop directly. Only the two managers are covered by
   * IdempotentRenameCheckpointFileManager (FileContext one is replaced by it when configured); the
   * others are outside its reach, see the comments.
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
    SortedSet<String> actual = SparkBytecodeScan.callers(SPARK_JARS, HADOOP_FS, "rename");
    // not covered: batch output commit (staged absolute paths, dynamic partition overwrite). The
    // rename sits in HadoopMapReduceCommitProtocol upstream and in CommitProtocolUtils on EMR.
    boolean upstream = actual.remove("org.apache.spark.internal.io.HadoopMapReduceCommitProtocol");
    boolean emr = actual.remove("org.apache.spark.internal.io.CommitProtocolUtils");
    assertTrue("no commit-protocol rename found; the scan may be broken", upstream || emr);
    if (SparkBytecodeScan.jarOf("org.apache.spark.streaming.Checkpoint") != null) {
      // not covered: DStream (legacy Spark Streaming) checkpoint; failures are logged and retried
      expected.add("org.apache.spark.streaming.CheckpointWriter");
    }
    assertEquals(expected, actual);
  }
}

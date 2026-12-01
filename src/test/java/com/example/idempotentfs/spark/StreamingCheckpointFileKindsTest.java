// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.example.idempotentfs.spark.StreamingFaultHarness.Outcome;
import com.example.idempotentfs.spark.StreamingFaultHarness.Shape;

/**
 * One real streaming query per kind of file Spark writes through CheckpointFileManager. For each
 * kind, only the renames of that kind lose their reply, on every run, and the query is restarted
 * from its checkpoint several times. With IdempotentRenameCheckpointFileManager the query must
 * never fail and the result must be exact (see StreamingFaultHarness). The stock manager runs the
 * same scenario for comparison.
 *
 * <p>The file kinds come from reading Spark 3.5: HDFSMetadataLog (offsets, commits, sink log,
 * source log), StreamMetadata, StateSchemaCompatibilityChecker, HDFSBackedStateStoreProvider,
 * RocksDBFileManager and StateStoreChangelogWriter are the callers of createAtomic.
 * SparkCheckpointWriteSitesTest fails if a Spark version adds another one.
 */
public class StreamingCheckpointFileKindsTest {

  private static final int RESTARTS = 4;
  private File dir;

  @Before
  public void setUp() throws IOException {
    dir = Files.createTempDirectory(new File("target").getAbsoluteFile().toPath(), "ckpt-kinds").toFile();
    LostReplyFileSystem.reset(false);
  }

  @After
  public void tearDown() {
    LostReplyFileSystem.reset(false);
  }

  /** Runs the scenario with the given manager; the fault is armed for the files matching regex. */
  private Outcome run(String manager, String scheme, Shape shape, String regex, String name) throws Exception {
    File root = new File(dir, name);
    try (StreamingFaultHarness h = new StreamingFaultHarness(root, scheme, manager)) {
      LostReplyFileSystem.armFor(regex, LostReplyFileSystem.Mode.THROW);
      return h.run(shape, RESTARTS, i -> { });
    }
  }

  private void assertSurvives(Shape shape, String regex, String name, String scheme) throws Exception {
    Outcome out = run(StreamingFaultHarness.IDEMPOTENT, scheme, shape, regex, name);
    int injected = LostReplyFileSystem.injected.get();
    assertTrue("the fault never hit a file matching " + regex + " (" + LostReplyFileSystem.injectedFor + ")",
        injected > 0);
    assertNull("query failed although only replies were lost, after " + out.firstFailedRun
        + " runs; injected for " + LostReplyFileSystem.injectedFor + ": " + out.rootCause(),
        out.failed() ? out.rootCause() : null);
    assertNull(StreamingFaultHarness.wrongResult(shape, out, RESTARTS));
    assertEquals("temp files left behind", 0,
        StreamingFaultHarness.leftoverTempFiles(new File(dir, name)).size());
  }

  /** What the stock manager does; printed so a run shows which file kinds really break it. */
  private boolean stockFails(Shape shape, String regex, String name, String scheme) throws Exception {
    Outcome out = run(StreamingFaultHarness.STOCK, scheme, shape, regex, name + "-stock");
    boolean hit = LostReplyFileSystem.injected.get() > 0;
    System.out.println("STOCK_BEHAVIOUR " + name + " injected=" + LostReplyFileSystem.injected.get()
        + " queryFailed=" + out.failed() + " resumable=" + out.resumedAfterFailure
        + (out.failed() ? " cause=" + out.rootCause() : ""));
    assertTrue("the fault never hit " + regex, hit);
    return out.failed();
  }

  // ---- the metadata log and stream metadata -------------------------------------------------

  private static final String METADATA = "/checkpoint/metadata$";
  private static final String OFFSETS = "/checkpoint/offsets/\\d+$";
  private static final String COMMITS = "/checkpoint/commits/\\d+$";

  @Test
  public void metadataFileLostReply() throws Exception {
    assertSurvives(Shape.STATELESS, METADATA, "metadata", "lostreply");
  }

  @Test
  public void offsetLogLostReply() throws Exception {
    assertSurvives(Shape.STATELESS, OFFSETS, "offsets", "lostreply");
  }

  @Test
  public void commitLogLostReply() throws Exception {
    assertSurvives(Shape.STATELESS, COMMITS, "commits", "lostreply");
  }

  // ---- HDFS-backed state store ---------------------------------------------------------------

  @Test
  public void stateSchemaFileLostReply() throws Exception {
    assertSurvives(Shape.STATE_HDFS, "/_metadata/schema$", "hdfs-schema", "lostreply");
  }

  @Test
  public void hdfsStateDeltaFileLostReply() throws Exception {
    assertSurvives(Shape.STATE_HDFS, "/state/\\d+/\\d+/\\d+\\.delta$", "hdfs-delta", "lostreply");
  }

  @Test
  public void hdfsStateSnapshotFileLostReply() throws Exception {
    assertSurvives(Shape.STATE_HDFS, "/state/\\d+/\\d+/\\d+\\.snapshot$", "hdfs-snapshot", "lostreply");
  }

  // ---- RocksDB state store -------------------------------------------------------------------

  @Test
  public void rocksDbVersionZipLostReply() throws Exception {
    assertSurvives(Shape.STATE_ROCKSDB, "/state/\\d+/\\d+/\\d+\\.zip$", "rocksdb-zip", "lostreply");
  }

  @Test
  public void rocksDbChangelogFileLostReply() throws Exception {
    assertSurvives(Shape.STATE_ROCKSDB_CHANGELOG, "/state/\\d+/\\d+/\\d+\\.changelog$", "rocksdb-changelog",
        "lostreply");
  }

  @Test
  public void rocksDbChangelogSnapshotZipLostReply() throws Exception {
    assertSurvives(Shape.STATE_ROCKSDB_CHANGELOG, "/state/\\d+/\\d+/\\d+\\.zip$", "rocksdb-changelog-zip",
        "lostreply");
  }

  // ---- file sink log and file source log -----------------------------------------------------

  @Test
  public void fileSinkLogBatchLostReply() throws Exception {
    assertSurvives(Shape.FILE_SINK, "/_spark_metadata/\\d+$", "sink-log", "lostreply");
  }

  @Test
  public void fileSinkLogCompactionLostReply() throws Exception {
    assertSurvives(Shape.FILE_SINK, "/_spark_metadata/\\d+\\.compact$", "sink-compact", "lostreply");
  }

  @Test
  public void fileSourceLogBatchLostReply() throws Exception {
    assertSurvives(Shape.FILE_SOURCE, "/sources/\\d+/\\d+$", "source-log", "lostreply");
  }

  @Test
  public void fileSourceLogCompactionLostReply() throws Exception {
    assertSurvives(Shape.FILE_SOURCE, "/sources/\\d+/\\d+\\.compact$", "source-compact", "lostreply");
  }

  // ---- everything at once, on the checksum file system a plain local path uses ----------------

  @Test
  public void everyFileKindAtOnceOnChecksumFileSystem() throws Exception {
    for (Shape shape : new Shape[] {Shape.STATELESS, Shape.STATE_HDFS, Shape.STATE_ROCKSDB,
        Shape.STATE_ROCKSDB_CHANGELOG, Shape.FILE_SINK, Shape.FILE_SOURCE}) {
      assertSurvives(shape, ".", "all-" + shape, "lostreplycrc");
    }
  }

  // ---- comparison: what the stock manager does ------------------------------------------------

  @Test
  public void stockManagerFailsOnTheLogFiles() throws Exception {
    assertTrue(stockFails(Shape.STATELESS, OFFSETS, "offsets", "lostreply"));
    assertTrue(stockFails(Shape.STATELESS, COMMITS, "commits", "lostreply"));
    assertTrue(stockFails(Shape.STATELESS, METADATA, "metadata", "lostreply"));
  }

  @Test
  public void stockManagerOnStateStoreFiles() throws Exception {
    stockFails(Shape.STATE_HDFS, "/state/\\d+/\\d+/\\d+\\.delta$", "hdfs-delta", "lostreply");
    stockFails(Shape.STATE_HDFS, "/state/\\d+/\\d+/\\d+\\.snapshot$", "hdfs-snapshot", "lostreply");
    stockFails(Shape.STATE_HDFS, "/_metadata/schema$", "hdfs-schema", "lostreply");
    stockFails(Shape.STATE_ROCKSDB, "/state/\\d+/\\d+/\\d+\\.zip$", "rocksdb-zip", "lostreply");
    stockFails(Shape.STATE_ROCKSDB_CHANGELOG, "/state/\\d+/\\d+/\\d+\\.changelog$", "rocksdb-changelog",
        "lostreply");
  }

  @Test
  public void stockManagerOnSinkAndSourceLogs() throws Exception {
    stockFails(Shape.FILE_SINK, "/_spark_metadata/\\d+$", "sink-log", "lostreply");
    stockFails(Shape.FILE_SINK, "/_spark_metadata/\\d+\\.compact$", "sink-compact", "lostreply");
    stockFails(Shape.FILE_SOURCE, "/sources/\\d+/\\d+$", "source-log", "lostreply");
    stockFails(Shape.FILE_SOURCE, "/sources/\\d+/\\d+\\.compact$", "source-compact", "lostreply");
  }
}

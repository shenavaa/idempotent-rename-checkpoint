// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;

import org.apache.spark.api.java.function.VoidFunction2;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;

/**
 * Runs a real Structured Streaming query again and again against the same checkpoint, on a file
 * system that loses rename replies (LostReplyFileSystem), and checks what the query delivered.
 *
 * <p>Every run uses Trigger.AvailableNow. With the rate-micro-batch source each run then processes
 * exactly one batch of {@link #ROWS} rows, so after N restarts the result is known exactly. That
 * checks more than "the query did not crash": lost or doubled state, offsets or sink-log entries
 * show up as a wrong total.
 */
final class StreamingFaultHarness implements AutoCloseable {

  static final String STOCK = "org.apache.spark.sql.execution.streaming.FileSystemBasedCheckpointFileManager";
  static final String IDEMPOTENT = IdempotentRenameCheckpointFileManager.class.getName();
  static final String ROCKSDB_PROVIDER =
      "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider";

  /** Rows per micro-batch; a multiple of {@link #KEYS}. */
  static final int ROWS = 20;
  static final int KEYS = 5;

  /** The kinds of query, each writing a different set of checkpoint files. */
  enum Shape {
    /** metadata, offsets, commits. */
    STATELESS,
    /** plus HDFS-backed state store: schema file, delta and snapshot files. */
    STATE_HDFS,
    /** plus RocksDB state store: version zip files and SST files. */
    STATE_ROCKSDB,
    /** RocksDB with changelog checkpointing: changelog files and snapshot zips. */
    STATE_ROCKSDB_CHANGELOG,
    /** File sink: its _spark_metadata log, including compaction. */
    FILE_SINK,
    /** File source: its sources/0 log, including compaction. */
    FILE_SOURCE
  }

  /** What one series of restarts produced. */
  static final class Outcome {
    final List<Throwable> failures = new ArrayList<>();
    /** Index (0-based) of the first run that failed, or -1. */
    int firstFailedRun = -1;
    int runs;
    final Set<Long> valuesSeen = new ConcurrentSkipListSet<>();
    final Map<Long, Long> countsByKey = new ConcurrentHashMap<>();
    long sinkRows = -1;
    boolean resumedAfterFailure;

    boolean failed() {
      return firstFailedRun >= 0;
    }

    Throwable rootCause() {
      Throwable t = failures.isEmpty() ? null : failures.get(0);
      while (t != null && t.getCause() != null && t.getCause() != t) {
        t = t.getCause();
      }
      return t;
    }
  }

  private final File root;
  private final String scheme;
  private final String fileManagerClass;
  private SparkSession spark;

  /**
   * @param root directory for checkpoint, sink and source data
   * @param scheme "lostreply" (plain) or "lostreplycrc" (checksum file system, like a local path)
   * @param fileManagerClass STOCK or IDEMPOTENT
   */
  StreamingFaultHarness(File root, String scheme, String fileManagerClass) {
    this.root = root;
    this.scheme = scheme;
    this.fileManagerClass = fileManagerClass;
  }

  File checkpointDir() {
    return new File(root, "checkpoint");
  }

  private String uri(String name) {
    return scheme + "://" + new File(root, name).getAbsolutePath();
  }

  private SparkSession session(Shape shape) {
    if (spark != null) {
      spark.stop();
    }
    SparkSession.Builder b = SparkSession.builder()
        .master("local[2]")
        .appName("lost-rename-reply")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.hadoop.fs.lostreply.impl", LostReplyFileSystem.class.getName())
        .config("spark.hadoop.fs.lostreplycrc.impl", LostReplyChecksumFileSystem.class.getName())
        .config("spark.hadoop.fs.lostreplycrc.impl.disable.cache", "true")
        .config("spark.sql.streaming.checkpointFileManagerClass", fileManagerClass)
        // Small thresholds, so snapshots, compaction and clean-up happen within a few batches.
        .config("spark.sql.streaming.stateStore.minDeltasForSnapshot", "1")
        .config("spark.sql.streaming.stateStore.maintenanceInterval", "200ms")
        .config("spark.sql.streaming.minBatchesToRetain", "2")
        .config("spark.sql.streaming.fileSink.log.compactInterval", "2")
        .config("spark.sql.streaming.fileSource.log.compactInterval", "2")
        .config("spark.sql.streaming.fileSink.log.cleanupDelay", "1");
    if (shape == Shape.STATE_ROCKSDB || shape == Shape.STATE_ROCKSDB_CHANGELOG) {
      b.config("spark.sql.streaming.stateStore.providerClass", ROCKSDB_PROVIDER);
    }
    if (shape == Shape.STATE_ROCKSDB_CHANGELOG) {
      b.config("spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled", "true");
    }
    spark = b.getOrCreate();
    return spark;
  }

  /**
   * Runs the query {@code restarts} times. {@code beforeRun} is called before each run (arm or
   * change the fault there). A failed run is recorded; one further run is made with the faults
   * switched off, to see whether the checkpoint can still be resumed.
   */
  Outcome run(Shape shape, int restarts, java.util.function.IntConsumer beforeRun) throws Exception {
    return run(shape, restarts, beforeRun, new Outcome());
  }

  // A manager-switch test keeps the same expected state across independent Spark sessions.
  Outcome run(Shape shape, int restarts, java.util.function.IntConsumer beforeRun, Outcome out)
      throws Exception {
    SparkSession s = session(shape);
    File input = new File(root, "input");
    if (shape == Shape.FILE_SOURCE) {
      Files.createDirectories(input.toPath());
    }
    for (int i = 0; i < restarts; i++) {
      if (shape == Shape.FILE_SOURCE) {
        writeInputFile(input, i);
      }
      beforeRun.accept(i);
      out.runs++;
      Throwable failure = runOnce(s, shape, out);
      if (failure != null) {
        out.failures.add(failure);
        out.firstFailedRun = i;
        // Resume with no fault: the checkpoint must still be usable.
        LostReplyFileSystem.armed = false;
        LostReplyFileSystem.loseDeleteReplies = false;
        out.resumedAfterFailure = runOnce(s, shape, out) == null;
        break;
      }
    }
    if (shape == Shape.FILE_SINK) {
      boolean wasArmed = LostReplyFileSystem.armed;
      LostReplyFileSystem.armed = false;
      out.sinkRows = s.read().schema("value LONG").json(uri("output")).count();
      LostReplyFileSystem.armed = wasArmed;
    }
    // Stop Spark here, with the fault still armed: state-store maintenance (snapshots, clean-up)
    // runs in a background thread and must be finished before the caller inspects the directory.
    close();
    awaitMaintenanceThread();
    return out;
  }

  /**
   * StateStore.stop() (called by SparkContext.stop()) only cancels the maintenance task; a run in
   * progress goes on. Wait until the thread is gone.
   */
  private static void awaitMaintenanceThread() throws InterruptedException {
    long deadline = System.currentTimeMillis() + 30_000;
    while (System.currentTimeMillis() < deadline) {
      boolean running = false;
      for (Thread t : Thread.getAllStackTraces().keySet()) {
        if (t.getName().startsWith("state-store-maintenance") && t.isAlive()) {
          running = true;
        }
      }
      if (!running) {
        return;
      }
      Thread.sleep(50);
    }
    throw new IllegalStateException("state-store maintenance thread still running after 30 s");
  }

  private static void writeInputFile(File dir, int index) throws IOException {
    StringBuilder sb = new StringBuilder();
    for (long v = (long) index * ROWS; v < (long) (index + 1) * ROWS; v++) {
      sb.append("{\"value\":").append(v).append("}\n");
    }
    Files.write(new File(dir, "file-" + String.format("%04d", index) + ".json").toPath(),
        sb.toString().getBytes(StandardCharsets.UTF_8));
  }

  private Throwable runOnce(SparkSession s, Shape shape, Outcome out) {
    StreamingQuery q = null;
    try {
      q = start(s, shape, out);
      if (!q.awaitTermination(120_000)) {
        throw new IllegalStateException("query did not terminate in 120 s");
      }
      return null;
    } catch (Throwable t) {
      return t;
    } finally {
      if (q != null && q.isActive()) {
        try {
          q.stop();
        } catch (Exception ignored) {
          // already failed
        }
      }
      awaitNoRunningTasks(s);
    }
  }

  /**
   * A failed query can leave tasks of its last stage running. The next run would then load the
   * same RocksDB instance while such a task still uses it, which crashes the JVM in native code
   * (use after close). Cancel and wait until nothing runs any more.
   */
  private static void awaitNoRunningTasks(SparkSession s) {
    s.sparkContext().cancelAllJobs();
    long deadline = System.currentTimeMillis() + 60_000;
    while (System.currentTimeMillis() < deadline) {
      if (s.sparkContext().statusTracker().getActiveStageIds().length == 0 && !taskThreadsRunning()) {
        return;
      }
      try {
        Thread.sleep(50);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
    throw new IllegalStateException("tasks still running 60 s after the query ended");
  }

  private static boolean taskThreadsRunning() {
    for (Map.Entry<Thread, StackTraceElement[]> e : Thread.getAllStackTraces().entrySet()) {
      if (!e.getKey().getName().startsWith("Executor task launch worker")) {
        continue;
      }
      // Idle pool threads park in the thread pool; busy ones are inside TaskRunner.run().
      for (StackTraceElement f : e.getValue()) {
        if (f.getClassName().equals("org.apache.spark.executor.Executor$TaskRunner")
            && f.getMethodName().equals("run")) {
          return true;
        }
      }
    }
    return false;
  }

  private StreamingQuery start(SparkSession s, Shape shape, Outcome out) throws Exception {
    String checkpoint = uri("checkpoint");
    Dataset<Row> in;
    if (shape == Shape.FILE_SOURCE) {
      in = s.readStream().schema("value LONG").option("maxFilesPerTrigger", "1")
          .json(uri("input"));
    } else {
      in = s.readStream().format("rate-micro-batch")
          .option("rowsPerBatch", String.valueOf(ROWS)).option("numPartitions", "2").load();
    }
    boolean stateful = shape == Shape.STATE_HDFS || shape == Shape.STATE_ROCKSDB
        || shape == Shape.STATE_ROCKSDB_CHANGELOG;
    if (stateful) {
      Dataset<Row> counts = in.groupBy(functions.expr("value % " + KEYS).as("k")).count();
      return counts.writeStream().outputMode("update").option("checkpointLocation", checkpoint)
          .trigger(Trigger.AvailableNow())
          .foreachBatch((VoidFunction2<Dataset<Row>, Long>) (batch, id) -> {
            for (Row r : batch.collectAsList()) {
              out.countsByKey.put(r.getLong(0), r.getLong(1));
            }
          }).start();
    }
    if (shape == Shape.FILE_SINK) {
      return in.select("value").writeStream().format("json").option("path", uri("output"))
          .option("checkpointLocation", checkpoint).trigger(Trigger.AvailableNow()).start();
    }
    return in.select("value").writeStream().option("checkpointLocation", checkpoint)
        .trigger(Trigger.AvailableNow())
        .foreachBatch((VoidFunction2<Dataset<Row>, Long>) (batch, id) -> {
          for (Row r : batch.collectAsList()) {
            out.valuesSeen.add(r.getLong(0));
          }
        }).start();
  }

  /**
   * Checks the result of {@code restarts} error-free runs; returns a description of what is wrong,
   * or null.
   */
  static String wrongResult(Shape shape, Outcome out, int restarts) {
    long total = (long) restarts * ROWS;
    switch (shape) {
      case STATELESS:
      case FILE_SOURCE:
        return out.valuesSeen.size() == total ? null
            : "sink saw " + out.valuesSeen.size() + " distinct values, expected " + total;
      case FILE_SINK:
        return out.sinkRows == total ? null
            : "sink holds " + out.sinkRows + " rows (read through _spark_metadata), expected " + total;
      default: {
        Map<Long, Long> expected = new TreeMap<>();
        for (long k = 0; k < KEYS; k++) {
          expected.put(k, total / KEYS);
        }
        Map<Long, Long> actual = new TreeMap<>(out.countsByKey);
        return expected.equals(actual) ? null
            : "state counts per key are " + actual + ", expected " + expected;
      }
    }
  }

  /** The temp files ("*.tmp") left in a directory tree. */
  static List<String> leftoverTempFiles(File dir) {
    List<String> found = new ArrayList<>();
    collect(dir, found);
    Collections.sort(found);
    return found;
  }

  private static void collect(File f, List<String> found) {
    File[] kids = f.listFiles();
    if (kids == null) {
      return;
    }
    for (File k : kids) {
      if (k.isDirectory()) {
        collect(k, found);
      } else if (k.getName().endsWith(".tmp")) {
        found.add(k.getAbsolutePath());
      }
    }
  }

  @Override
  public void close() {
    if (spark != null) {
      spark.stop();
      spark = null;
    }
  }
}

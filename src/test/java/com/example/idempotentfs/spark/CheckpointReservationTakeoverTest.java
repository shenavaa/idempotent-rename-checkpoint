// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Collectors;

import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * End to end: a real query is killed while it holds the reservation for {@code offsets/1}, exactly
 * as a crashed driver would leave it. A restart of the same query, in a fresh Spark session, must
 * take the reservation over on its own and commit the batch; a different query must not.
 */
public class CheckpointReservationTakeoverTest {

  private static final String FM_CONF = "spark.sql.streaming.checkpointFileManagerClass";

  @Rule public final TemporaryFolder temp = TemporaryFolder.builder().assureDeletion().build();

  private SparkSession spark;

  @After
  public void tearDown() {
    HaltingRawFileSystem.haltAt = null;
    if (spark != null) spark.stop();
  }

  /**
   * Parks the publishing thread at the raw rename of the target, forever, with the guard held. From
   * the filesystem's point of view this is a driver that stopped mid-publish: the lock stays until
   * the test releases it (standing in for process death), and no close() ever runs.
   */
  public static final class HaltingLocalFileSystem extends LocalFileSystem {
    public HaltingLocalFileSystem() {
      super(new HaltingRawFileSystem());
    }
  }

  public static final class HaltingRawFileSystem extends RawLocalFileSystem {
    static volatile String haltAt;
    static final java.util.concurrent.CountDownLatch parked = new java.util.concurrent.CountDownLatch(1);
    static volatile Thread parkedThread;

    @Override
    public boolean rename(org.apache.hadoop.fs.Path src, org.apache.hadoop.fs.Path dst) throws IOException {
      String target = haltAt;
      if (target != null && dst.getName().equals(target) && src.getName().endsWith(".tmp")) {
        haltAt = null;
        parkedThread = Thread.currentThread();
        parked.countDown();
        while (true) {
          java.util.concurrent.locks.LockSupport.park(); // interrupt-proof: a dead driver does not resume
        }
      }
      return super.rename(src, dst);
    }
  }

  private SparkSession session(String appName) {
    if (spark != null) spark.stop();
    spark = SparkSession.builder()
        .master("local[2]")
        .appName(appName)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.hadoop.fs.file.impl", HaltingLocalFileSystem.class.getName())
        .config("spark.hadoop.fs.file.impl.disable.cache", "true")
        .config(FM_CONF, IdempotentRenameCheckpointFileManager.class.getName())
        .getOrCreate();
    return spark;
  }

  private StreamingQuery start(SparkSession s, String checkpoint, String name) throws Exception {
    Dataset<Row> in = s.readStream().format("rate").option("rowsPerSecond", "50").load();
    return in.writeStream().format("noop").queryName(name).option("checkpointLocation", checkpoint)
        .trigger(Trigger.ProcessingTime("200 milliseconds")).start();
  }

  private List<String> reservationFiles(Path offsets) throws IOException {
    try (var entries = Files.list(offsets)) {
      return entries.map(p -> p.getFileName().toString())
          .filter(n -> n.startsWith(".checkpoint-rename-")).sorted().collect(Collectors.toList());
    }
  }

  /** A same-query writer against a live holder must be refused by liveness, not identity. */
  private void assertRefusedByLock(SparkSession s, String checkpoint, java.util.UUID queryId) throws IOException {
    var conf = s.sessionState().newHadoopConf();
    conf.set(IdempotentRenameCheckpointFileManager.QUERY_ID_KEY, queryId.toString());
    conf.set(IdempotentRenameCheckpointFileManager.RUN_ID_KEY, java.util.UUID.randomUUID().toString());
    var fm = new IdempotentRenameCheckpointFileManager(new org.apache.hadoop.fs.Path(checkpoint, "offsets"), conf);
    var out = fm.createAtomic(new org.apache.hadoop.fs.Path(checkpoint, "offsets/1"), false);
    out.write("v1\n{}\n0\n".getBytes());
    IOException refused = null;
    try {
      out.close();
    } catch (IOException e) {
      refused = e;
    }
    assertNotNull("a live holder must be refused", refused);
    assertTrue(refused.getMessage(), refused.getMessage().contains("its owner is alive"));
  }

  /**
   * The parked writer lives in this JVM, so its lock cannot die with a process. Release it through
   * the guard's own record of the locks this process holds. That is what the kernel does when a
   * process exits: the lock disappears, the files stay, and close() never runs.
   */
  private static void releaseLockLikeADeadProcess() throws Exception {
    var field = CheckpointRenameGuard.Mount.class.getDeclaredField("HELD_BY_THIS_PROCESS");
    field.setAccessible(true);
    var held = new java.util.ArrayList<>(((java.util.Map<?, ?>) field.get(null)).values());
    assertTrue("the parked writer must hold its claim lock", !held.isEmpty());
    for (Object lock : held) ((java.io.Closeable) lock).close();
  }

  @Test
  public void aRestartOfTheSameQueryTakesOverItsOwnCrashedReservation() throws Exception {
    File root = temp.newFolder("ckpt");
    String checkpoint = "file://" + root.getAbsolutePath();
    Path offsets = root.toPath().resolve("offsets");

    // Run 1: park while publishing offsets/1, guard held. Then "die": release the fcntl lock the
    // way the kernel does for a dead process, without ever running the guard's close().
    SparkSession first = session("takeover-run-1");
    HaltingRawFileSystem.haltAt = "1";
    StreamingQuery q1 = start(first, checkpoint, "q");
    assertTrue("run 1 never reached the offsets/1 rename", HaltingRawFileSystem.parked.await(60, java.util.concurrent.TimeUnit.SECONDS));
    java.util.UUID queryId = q1.id();
    List<String> left = reservationFiles(offsets);
    assertEquals("a writer parked inside the guard holds exactly its .lock and .claim: " + left, 2, left.size());
    String claimName = left.stream().filter(n -> n.endsWith(".claim")).findFirst().orElseThrow();
    // While it is alive and parked, even the same query is refused by the lock.
    assertRefusedByLock(first, checkpoint, queryId);
    releaseLockLikeADeadProcess();
    // Read the claim only now: opening a file this JVM has locked would itself drop the lock.
    String claimText = Files.readString(offsets.resolve(claimName));
    assertTrue("the claim must name the query: " + claimText, claimText.contains("query=" + queryId));
    assertTrue("the claim must record a held lock: " + claimText, claimText.contains("lock=fcntl"));
    // Spark's session is torn down with the publishing thread still parked; it never runs close().
    first.stop();
    spark = null;

    // A different query over the same checkpoint directory is a misconfiguration: refused.
    SparkSession stranger = session("takeover-stranger");
    var conf = stranger.sessionState().newHadoopConf();
    conf.set(IdempotentRenameCheckpointFileManager.QUERY_ID_KEY, java.util.UUID.randomUUID().toString());
    conf.set(IdempotentRenameCheckpointFileManager.RUN_ID_KEY, java.util.UUID.randomUUID().toString());
    var fm = new IdempotentRenameCheckpointFileManager(new org.apache.hadoop.fs.Path(checkpoint, "offsets"), conf);
    var out = fm.createAtomic(new org.apache.hadoop.fs.Path(checkpoint, "offsets/1"), false);
    out.write("v1\n{}\n0\n".getBytes());
    IOException refused = null;
    try {
      out.close();
    } catch (IOException e) {
      refused = e;
    }
    assertNotNull("another query must be refused", refused);
    assertTrue(refused.getMessage(), refused.getMessage().contains("belongs to query " + queryId));
    assertEquals("the refused writer must leave the pair untouched", 2, reservationFiles(offsets).size());
    stranger.stop();
    spark = null;

    // Run 2: the same query restarts in a fresh session. Its metadata/ gives it the same id and a
    // new runId. It must take over on its own and get past batch 1.
    SparkSession second = session("takeover-run-2");
    StreamingQuery q2 = start(second, checkpoint, "q");
    assertEquals("a restart keeps the query id", queryId, q2.id());
    long deadline = System.currentTimeMillis() + 60_000;
    while (System.currentTimeMillis() < deadline && q2.isActive()
        && (q2.lastProgress() == null || q2.lastProgress().batchId() < 3)) {
      Thread.sleep(100);
    }
    assertTrue("restart failed: " + (q2.exception().isDefined() ? q2.exception().get() : ""), q2.isActive());
    assertTrue("restart did not advance past the crashed batch", q2.lastProgress().batchId() >= 3);
    q2.stop();
    assertTrue("offsets/1 was committed by the restart", Files.isRegularFile(offsets.resolve("1")));
    assertEquals("no reservation may survive a clean stop", List.of(), reservationFiles(offsets));
  }
}

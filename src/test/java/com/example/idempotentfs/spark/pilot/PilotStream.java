// SPDX-License-Identifier: MIT-0

package com.example.idempotentfs.spark.pilot;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.SYNC;
import static java.nio.file.StandardOpenOption.WRITE;

import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.zip.CRC32;

import com.example.idempotentfs.spark.IdempotentRenameCheckpointFileManager;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.util.JsonSerialization;
import org.apache.spark.api.java.function.VoidFunction2;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.execution.streaming.CheckpointFileManager.CancellableFSDataOutputStream;
import org.apache.spark.sql.execution.streaming.FileSystemBasedCheckpointFileManager;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;

/** One driver and one finite input file per batch. The launcher owns phase claims and exclusion. */
public final class PilotStream {
  private PilotStream() { }

  private static final int ROWS = 20, KEYS = 5, PARTITIONS = 2;
  private static final String PROVIDER = "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider";
  private static final String SHUFFLE = "spark.sql.shuffle.partitions";
  private static final String STORE = "spark.sql.streaming.stateStore.providerClass";
  private static final String MANAGER = "spark.sql.streaming.checkpointFileManagerClass";
  // The production guard hashes the destination basename (UTF-8 "1"), not its full path.
  private static final String MARKER = ".checkpoint-rename-"
      + "6b86b273ff34fce19d6b804eff5a3f5747ada4eaa22f1d49c01e52ddb7875b4b.lock";

  private static Path stream(PilotRun r) { return r.root.resolve("stream"); }
  private static Path checkpoint(PilotRun r) { return stream(r).resolve("checkpoint"); }
  private static Path target(PilotRun r) { return checkpoint(r).resolve("offsets/1"); }
  static Path orphanMarker(PilotRun r) { return target(r).resolveSibling(MARKER); }
  private static Path input(PilotRun r, int id) { return stream(r).resolve("input/batch-" + id + ".json"); }
  private static Path sink(PilotRun r, int id) { return stream(r).resolve("sink/batch-" + id + ".tsv"); }

  private static org.apache.hadoop.fs.Path hpath(Path p) {
    return new org.apache.hadoop.fs.Path(p.toUri());
  }

  static void seed(PilotRun r) throws Exception {
    Files.createDirectory(stream(r)); // Do not adopt or clear an existing stream directory.
    Files.createDirectory(stream(r).resolve("input"));
    Files.createDirectory(stream(r).resolve("sink"));
    writeNew(input(r, 0), inputText(0));
    UUID id = runBatch(r, "seed", 0, false, false);
    Baseline baseline = inspect(r, 0, 0, false);
    require(baseline.queryId().equals(id), "Seed metadata does not match running query " + id);
    writeNew(stream(r).resolve("seed.receipt"), baseline.receipt());
    report("seed", id, 0, "idempotent");
  }

  static void crash(PilotRun r) throws Exception {
    verifySeed(r, 0, 0, false);
    writeNew(input(r, 1), inputText(1));
    runBatch(r, "crash", 1, false, true);
    throw new IOException("Crash query returned without halting at the guarded raw rename");
  }

  static void orphan(PilotRun r) throws Exception {
    r.await("crash-exited"); // The launcher, not the signal inside the dying JVM, proves exit 73.
    verifyBeforeRemoval(r);
    // The halted owner recorded who it was. A contender that is not that query, or that has no
    // identity at all, must be refused even though the owner is dead. The same query's restart is
    // the only writer allowed to take over, and only in the resume stage.
    String claim = claimText(r);
    UUID owner = UUID.fromString(text(stream(r).resolve("seed.receipt")).lines()
        .filter(l -> l.startsWith("queryId=")).findFirst().orElseThrow().substring("queryId=".length()));
    require(claim.contains("query=" + owner + "\n"), "Claim does not name the seed query: " + claim);
    require(claim.contains("lock=fcntl\n"), "Claim does not record a held lock: " + claim);
    var dst = hpath(target(r));
    Configuration conf = new Configuration(false);
    conf.setClass("fs.file.impl", LocalFileSystem.class, FileSystem.class);
    conf.setBoolean("fs.file.impl.disable.cache", true);
    conf.set(IdempotentRenameCheckpointFileManager.QUERY_ID_KEY, UUID.randomUUID().toString()); // another query
    conf.set(IdempotentRenameCheckpointFileManager.RUN_ID_KEY, UUID.randomUUID().toString());
    var manager = new IdempotentRenameCheckpointFileManager(dst, conf);
    try (var fs = manager.fs()) {
      CancellableFSDataOutputStream out = manager.createAtomic(dst, false);
      try {
        out.write("pilot contention probe\n".getBytes(UTF_8));
      } catch (IOException e) {
        out.cancel();
        throw e;
      }
      try {
        out.close();
        throw new IllegalStateException("Contender published offsets/1 through an existing reservation");
      } catch (IOException busy) {
        if (busy instanceof org.apache.hadoop.fs.FileAlreadyExistsException
            || !(busy.getCause() instanceof java.nio.file.FileAlreadyExistsException exists)
            || !orphanMarker(r).toString().equals(exists.getFile())
            || !busy.getMessage().contains("belongs to query " + owner)) {
          throw new IOException("Expected reservation BUSY (other query) with NIO EEXIST at " + orphanMarker(r), busy);
        }
      }
    }
    verifyBeforeRemoval(r); // Failed close must not have removed/replaced the guard or published data.
    System.out.println("{\"streamPhase\":\"orphan\",\"batchIds\":[0],\"target\":\"offsets/1\","
        + "\"finalPresent\":false,\"markerPresent\":true,\"contender\":\"BUSY_OTHER_QUERY\"}");
  }

  /** Read-only, also on failure: no probe, Spark query, Hadoop checksum quarantine, or unlink. */
  static void verifyBeforeRemoval(PilotRun r) throws Exception {
    verifySeed(r, 0, 1, true);
    String recorded = text(stream(r).resolve("crash-marker.inode"));
    require(recorded.equals(markerInode(r) + "\n"), "Not the marker observed at the raw rename");
  }

  static void resume(PilotRun r) throws Exception {
    // The reservation the halted owner left is still in place: this stage proves the restart of
    // the same query takes it over by itself, because the owner's lock died with its process.
    verifySeed(r, 0, 1, true);
    UUID id = runBatch(r, "resume", 1, false, false);
    require(id.equals(verifySeed(r, 1, 1, false)), "Resume used a different query ID");
    report("resume", id, 1, "idempotent");
  }

  static void rollback(PilotRun r) throws Exception {
    verifySeed(r, 1, 1, false);
    writeNew(input(r, 2), inputText(2));
    UUID id = runBatch(r, "rollback", 2, true, false);
    require(id.equals(verifySeed(r, 2, 2, false)), "Rollback used a different query ID");
    report("rollback", id, 2, "stock-filesystem");
  }

  private static void report(String phase, UUID id, int last, String manager) {
    List<Integer> ids = IntStream.rangeClosed(0, last).boxed().toList();
    System.out.println("{\"streamPhase\":\"" + phase + "\",\"queryId\":\"" + id + "\",\"manager\":\"" + manager
        + "\",\"batchIds\":" + ids + ",\"rows\":" + ((last + 1) * ROWS) + ",\"keys\":" + KEYS
        + ",\"countPerKey\":" + ((last + 1) * ROWS / KEYS) + "}");
  }

  private static UUID runBatch(PilotRun r, String phase, int batchId, boolean stock, boolean crash)
      throws Exception {
    Path work = Files.createDirectory(stream(r).resolve("work-" + phase));
    String manager = stock ? FileSystemBasedCheckpointFileManager.class.getName()
        : IdempotentRenameCheckpointFileManager.class.getName();
    String fs = (crash ? CrashLocalFileSystem.class : LocalFileSystem.class).getName();
    var builder = SparkSession.builder().appName("checkpoint-pilot-" + phase).master("local[2]")
        .config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.ui.enabled", "false").config("spark.eventLog.enabled", "false")
        .config("spark.local.dir", Files.createDirectory(work.resolve("local")).toString())
        .config("spark.sql.warehouse.dir", hpath(work.resolve("warehouse")).toString())
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.hadoop.hadoop.tmp.dir", work.resolve("hadoop").toString())
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .config("spark.hadoop.fs.file.impl.disable.cache", "true").config("spark.hadoop.fs.file.impl", fs)
        .config(MANAGER, manager).config(STORE, PROVIDER).config(SHUFFLE, Integer.toString(PARTITIONS))
        .config("spark.sql.streaming.minBatchesToRetain", "100")
        .config("spark.sql.streaming.fileSource.log.compactInterval", "10")
        .config("spark.sql.streaming.stateStore.minDeltasForSnapshot", "100")
        .config("spark.sql.streaming.noDataMicroBatches.enabled", "false")
        .config("spark.sql.streaming.stopTimeout", "10000");
    require(SparkSession.getActiveSession().isEmpty() && SparkSession.getDefaultSession().isEmpty(),
        "Pilot requires its own Spark driver");
    try (SparkSession spark = builder.getOrCreate()) {
      require("local[2]".equals(spark.sparkContext().master()) && manager.equals(spark.conf().get(MANAGER))
          && fs.equals(spark.sparkContext().hadoopConfiguration().get("fs.file.impl")), "Unexpected Spark setup");
      Dataset<Row> rows = spark.readStream().schema("value LONG").option("mode", "FAILFAST")
          .option("maxFilesPerTrigger", "1").json(hpath(stream(r).resolve("input")).toString());
      Dataset<Row> totals = rows.groupBy(functions.expr("value % " + KEYS).as("k"))
          .agg(functions.count("value").as("n"), functions.sum("value").as("s"));
      String output = sink(r, batchId).toString();
      VoidFunction2<Dataset<Row>, Long> deliver = (batch, id) -> {
        require(!crash, "Crash batch reached the sink; the raw rename was not intercepted");
        require(id == batchId, "Unexpected sink batch " + id + "; expected " + batchId);
        writeBatch(Path.of(output), batch, batchId);
      };
      StreamingQuery q = null;
      if (crash) armed = r; // Only this disposable JVM, only until this query ends/fails.
      try {
        q = totals.writeStream().outputMode("update").foreachBatch(deliver)
            .option("checkpointLocation", hpath(checkpoint(r)).toString()).trigger(Trigger.AvailableNow()).start();
        require(q.awaitTermination(120_000), "Timed out waiting for pilot batch " + batchId);
        return q.id();
      } finally {
        armed = null;
        if (q != null && q.isActive()) q.stop();
      }
    }
  }

  private static String inputText(int id) {
    StringBuilder s = new StringBuilder();
    for (int v = id * ROWS; v < (id + 1) * ROWS; v++) s.append("{\"value\":").append(v).append("}\n");
    return s.toString();
  }

  // Keys are 0..4. The values for key k are k, k+5, ...; sums distinguish replay of a different
  // range with the same key histogram. Materialize the actual rows, not the oracle, in the sink.
  private static String expectedBatch(int id) {
    StringBuilder s = new StringBuilder();
    long n = (id + 1L) * ROWS / KEYS;
    for (int k = 0; k < KEYS; k++) {
      s.append(k).append('\t').append(n).append('\t').append(n * k + KEYS * n * (n - 1) / 2).append('\n');
    }
    return s.toString();
  }

  private static void writeBatch(Path output, Dataset<Row> batch, int id) throws IOException {
    List<Row> rows = new ArrayList<>(batch.collectAsList()); // one action: fully consume stateful output
    rows.sort(java.util.Comparator.comparingLong(row -> row.getLong(0)));
    StringBuilder s = new StringBuilder();
    for (Row row : rows) {
      s.append(row.getLong(0)).append('\t').append(row.getLong(1)).append('\t').append(row.getLong(2)).append('\n');
    }
    require(expectedBatch(id).contentEquals(s), "Incorrect aggregates for batch " + id + ": " + s);
    // The probe kills the writer BEFORE any sink action. A duplicate delivery here is an error,
    // not an invitation to overwrite/deduplicate. Only the coordinating driver writes this file.
    writeNew(output, s.toString());
  }

  private static void writeNew(Path p, String s) throws IOException {
    Files.writeString(p, s, UTF_8, CREATE_NEW, WRITE, SYNC);
  }

  private static volatile PilotRun armed;

  /** Hadoop needs a public zero-argument constructor. Keep the ordinary LocalFileSystem CRC writer. */
  public static final class CrashLocalFileSystem extends LocalFileSystem {
    public CrashLocalFileSystem() { super(new CrashRawFileSystem()); }
  }

  private static final class CrashRawFileSystem extends RawLocalFileSystem {
    @Override
    public boolean rename(org.apache.hadoop.fs.Path src, org.apache.hadoop.fs.Path dst) throws IOException {
      PilotRun r = armed;
      if (r != null && target(r).equals(pathToFile(dst).toPath())) {
        Path from = pathToFile(src).toPath();
        require(from.getParent().equals(target(r).getParent()) && from.getFileName().toString().startsWith(".1.")
            && from.getFileName().toString().endsWith(".tmp"), "Not Spark's private offsets/1 temp: " + src);
        requireAbsent(target(r));
        requireAbsent(crc(target(r)));
        checkOffset(from, 1); // underlying stream and its matching CRC have actually been closed
        writeNew(stream(r).resolve("crash-marker.inode"), markerInode(r) + "\n");
        System.out.println("{\"streamPhase\":\"crash\",\"point\":\"before-raw-offsets/1-rename\",\"guardHeld\":true}");
        System.out.flush();
        r.signal("stream-crash-point");
        Runtime.getRuntime().halt(73); // this disposable writer only; no finally/shutdown/guard release
        throw new AssertionError("halt returned");
      }
      return super.rename(src, dst);
    }
  }

  private static long markerInode(PilotRun r) throws IOException {
    Path p = orphanMarker(r);
    require(p.equals(p.toRealPath()), "Refusing aliased marker: " + p);
    var a = Files.readAttributes(p, BasicFileAttributes.class, NOFOLLOW_LINKS);
    require(a.isRegularFile() && a.size() <= 4096, "Expected a small reservation file: " + p);
    return (long) Files.getAttribute(p, "unix:ino", NOFOLLOW_LINKS);
  }

  /** The owner identity the halted writer recorded in its claim; the takeover decides on it. */
  static String claimText(PilotRun r) throws IOException {
    Path claim = orphanClaim(r);
    require(!claim.equals(orphanMarker(r)), "No claim shares the marker's inode");
    return Files.readString(claim);
  }

  /**
   * The interrupted owner's private claim, found by the inode the reservation link resolves to.
   * Returns the marker itself when no sibling claim is present, so callers can compare paths.
   */
  static Path orphanClaim(PilotRun r) throws IOException {
    Path marker = orphanMarker(r);
    if (!Files.exists(marker, NOFOLLOW_LINKS)) return marker;
    long inode = (long) Files.getAttribute(marker, "unix:ino", NOFOLLOW_LINKS);
    try (var siblings = Files.list(marker.getParent())) {
      for (Path p : siblings.toList()) {
        if (!p.getFileName().toString().endsWith(".claim") || Files.isSymbolicLink(p)) continue;
        if (inode == (long) Files.getAttribute(p, "unix:ino", NOFOLLOW_LINKS)) return p;
      }
    }
    return marker;
  }

  // Record seed identity and a fingerprint of the verified batch-0 files outside the checkpoint.
  // Subsequent clients recompute it. CRC verification alone would not detect a different, valid pair.
  private record Baseline(UUID queryId, String sha256) {
    String receipt() { return "queryId=" + queryId + "\nbatch0.sha256=" + sha256 + "\n"; }
  }

  private static UUID verifySeed(PilotRun r, int committed, int enumerated, boolean reserved) throws Exception {
    Baseline b = inspect(r, committed, enumerated, reserved);
    require(b.receipt().equals(text(stream(r).resolve("seed.receipt"))), "Batch 0 differs from the seed receipt");
    return b.queryId();
  }

  /** enumerated may be one ahead of committed: FileStreamSource logs discovery BEFORE the offset rename. */
  private static Baseline inspect(PilotRun r, int committed, int enumerated, boolean reserved) throws Exception {
    Path cp = checkpoint(r);
    // No directories or files in the checkpoint may be symlinks, and no other reservation is safe
    // to ignore on restart (especially with a stock manager that doesn't use the guard).
    require(cp.equals(cp.toRealPath()), "Refusing aliased checkpoint: " + cp);
    try (var paths = Files.walk(cp)) {
      for (Path p : paths.toList()) {
        require(!Files.isSymbolicLink(p), "Unexpected symlink: " + p);
        if (p.getFileName().toString().startsWith(".checkpoint-rename-")) {
          // A reservation is a hard link to the owner's private claim, so an interrupted writer
          // leaves both names behind. Either is expected here; nothing else is.
          require(reserved && (p.equals(orphanMarker(r)) || p.equals(orphanClaim(r))),
              "Unexpected reservation: " + p);
        }
      }
    }
    if (reserved) markerInode(r); else requireAbsent(orphanMarker(r));
    for (String dir : List.of("offsets", "commits")) {
      Path next = cp.resolve(dir).resolve(Integer.toString(committed + 1));
      requireAbsent(next);
      requireAbsent(crc(next));
    }
    for (int p = 0; p < PARTITIONS; p++) {
      // State-store versions are 1-based. No task of the interrupted batch may have committed.
      Path nextState = cp.resolve("state/0/" + p + "/" + (committed + 2) + ".delta");
      requireAbsent(nextState);
      requireAbsent(crc(nextState));
    }

    Set<String> ids = ids(committed);
    checkNames(cp.resolve("offsets"), ids, true);
    checkNames(cp.resolve("commits"), ids, true);
    checkNames(cp.resolve("sources/0"), ids(enumerated), true);
    Set<String> inputs = new HashSet<>(), outputs = new HashSet<>();
    for (int i = 0; i <= enumerated; i++) {
      Path in = input(r, i);
      inputs.add(in.getFileName().toString());
      require(text(in).equals(inputText(i)), "Wrong input file: " + in);
      Path source = cp.resolve("sources/0/" + i);
      Map<?, ?> entry = json(logLines(source, 2).get(1));
      require(Integer.valueOf(i).equals(entry.get("batchId")) && entry.get("path") instanceof String uri
          && Path.of(URI.create(uri)).equals(in), "Source log refers to wrong input: " + source);
    }
    Map<?, ?> seedSettings = null;
    for (int i = 0; i <= committed; i++) {
      Map<?, ?> settings = checkOffset(cp.resolve("offsets/" + i), i);
      if (i == 0) seedSettings = settings;
      require(settings.equals(seedSettings), "Checkpointed SQL settings changed in batch " + i);
      Path commit = cp.resolve("commits/" + i);
      require(json(logLines(commit, 2).get(1)).equals(Map.of("nextBatchWatermarkMs", 0)), "Wrong commit: " + commit);
      Path out = sink(r, i);
      outputs.add(out.getFileName().toString());
      require(text(out).equals(expectedBatch(i)), "Incorrect durable batch: " + out);
      for (int p = 0; p < PARTITIONS; p++) {
        checkedBytes(cp.resolve("state/0/" + p + "/" + (i + 1) + ".delta"));
      }
    }
    checkNames(stream(r).resolve("input"), inputs, false);
    checkNames(stream(r).resolve("sink"), outputs, false); // no extra file, duplicate row, or missing batch

    UUID id = UUID.fromString((String) json(new String(checkedBytes(cp.resolve("metadata")), UTF_8)).get("id"));
    var digest = MessageDigest.getInstance("SHA-256");
    for (String name : List.of("metadata", "offsets/0", "commits/0", "sources/0/0", "state/0/0/_metadata/schema",
        "state/0/0/1.delta", "state/0/1/1.delta")) {
      byte[] data = checkedBytes(cp.resolve(name));
      digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(data.length).array());
      digest.update(data);
    }
    return new Baseline(id, HexFormat.of().formatHex(digest.digest()));
  }

  private static Set<String> ids(int last) {
    return IntStream.rangeClosed(0, last).mapToObj(Integer::toString).collect(Collectors.toSet());
  }

  private static void checkNames(Path dir, Set<String> expected, boolean sparkLog) throws IOException {
    require(dir.equals(dir.toRealPath()), "Refusing aliased directory: " + dir);
    // The raw halt leaves a private .tmp/.crc pair. Failed contender close may leave another.
    // Neither is a published log entry and neither is garbage-collected by the pilot.
    try (var paths = Files.list(dir)) {
      Set<String> names = paths.map(p -> p.getFileName().toString())
          .filter(n -> !sparkLog || !n.startsWith(".")).collect(Collectors.toSet());
      require(names.equals(expected), "Unexpected entries in " + dir + ": " + names + "; expected " + expected);
    }
  }

  private static Map<?, ?> checkOffset(Path offset, int id) throws IOException {
    List<String> lines = logLines(offset, 3);
    require(json(lines.get(2)).equals(Map.of("logOffset", id)), "Wrong source offset in " + offset);
    Object conf = json(lines.get(1)).get("conf");
    if (!(conf instanceof Map<?, ?> settings) || !Integer.toString(PARTITIONS).equals(settings.get(SHUFFLE))
        || !PROVIDER.equals(settings.get(STORE))) throw new IOException("Wrong offset settings: " + offset);
    return settings;
  }

  private static Map<?, ?> json(String s) throws IOException {
    return JsonSerialization.mapReader().readValue(s);
  }

  private static List<String> logLines(Path p, int n) throws IOException {
    List<String> lines = new String(checkedBytes(p), UTF_8).lines().toList();
    require(lines.size() == n && lines.get(0).equals("v1"), "Malformed v1 checkpoint log: " + p);
    return lines;
  }

  private static Path crc(Path p) { return p.resolveSibling("." + p.getFileName() + ".crc"); }

  // LocalFileSystem's checksum reader can accept a missing header or quarantine bad data in a
  // writable ancestor. Inspection must do neither. Verify every CRC32 chunk using read-only NIO.
  private static byte[] checkedBytes(Path p) throws IOException {
    byte[] data = readSmallFile(p);
    ByteBuffer sums = ByteBuffer.wrap(readSmallFile(crc(p)));
    require(data.length > 0 && sums.remaining() >= 8 && sums.getInt() == 0x63726300,
        "Empty data or invalid Hadoop CRC header: " + p);
    int chunk = sums.getInt();
    require(chunk > 0 && sums.remaining() == 4 * (1 + (data.length - 1) / (long) chunk),
        "Incomplete or extra CRC chunks: " + p);
    CRC32 crc = new CRC32();
    for (int off = 0; off < data.length; ) {
      int n = Math.min(chunk, data.length - off);
      crc.reset();
      crc.update(data, off, n);
      require(sums.getInt() == (int) crc.getValue(), "Bad CRC for " + p + " at " + off);
      off += n;
    }
    return data;
  }

  private static byte[] readSmallFile(Path p) throws IOException {
    require(p.equals(p.toRealPath()), "Refusing aliased evidence: " + p);
    var a = Files.readAttributes(p, BasicFileAttributes.class, NOFOLLOW_LINKS);
    require(a.isRegularFile() && a.size() <= 1_048_576, "Not a small pilot file: " + p);
    return Files.readAllBytes(p);
  }

  private static String text(Path p) throws IOException { return new String(readSmallFile(p), UTF_8); }

  private static void requireAbsent(Path p) throws IOException {
    require(Files.notExists(p, NOFOLLOW_LINKS), "Cannot prove absence of " + p);
  }

  private static void require(boolean ok, String error) throws IOException {
    if (!ok) throw new IOException(error);
  }
}

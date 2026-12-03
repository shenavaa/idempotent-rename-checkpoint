# SPDX-License-Identifier: MIT-0
"""Structured Streaming checkpoint benchmark.

Runs N concurrent rate-micro-batch -> noop queries with the default trigger, so the micro-batch
rate is bounded by checkpoint I/O (offset log, commit log and, if stateful, the state store), and
collects Spark's own per-batch durationMs breakdown from StreamingQueryProgress.

Usage (spark-submit or EMR on EKS entryPoint):
    ss_checkpoint_bench.py <checkpoint base URI> <seconds> <queries> <true|false stateful> <label>

Set spark.sql.streaming.checkpointFileManagerClass to compare managers; the script reports both
the configured value and the class Spark actually resolved for the checkpoint path. Prints one
CONFIG line at start and one RESULT_JSON line at the end. Used for the numbers in README.md.
"""
import json, sys, time, statistics, threading
from pyspark.sql import SparkSession, functions as F

base, seconds, queries, stateful, label = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4] == "true", sys.argv[5]
spark = SparkSession.builder.appName("ss-ckpt-bench-" + label).getOrCreate()
spark.sparkContext.setLogLevel("WARN")
jvm, hconf = spark._jvm, spark._jsparkSession.sessionState().newHadoopConf()
HPath = jvm.org.apache.hadoop.fs.Path
fs = HPath(base).getFileSystem(hconf)
manager_conf = spark.conf.get("spark.sql.streaming.checkpointFileManagerClass", "(default)")
try:
    cfm = getattr(getattr(jvm.org.apache.spark.sql.execution.streaming, "CheckpointFileManager$"), "MODULE$")
    manager_actual = cfm.create(HPath(base), hconf).getClass().getName()
except Exception as e:
    manager_actual = "(unresolved: %s)" % type(e).__name__
print("CONFIG label=%s checkpoint=%s fs=%s managerConf=%s managerActual=%s stateful=%s queries=%d seconds=%d spark=%s" % (
    label, base, fs.getClass().getName(), manager_conf, manager_actual, stateful, queries, seconds, spark.version), flush=True)

def start(i):
    df = spark.readStream.format("rate-micro-batch").option("rowsPerBatch", 20).option("numPartitions", 1).load()
    if stateful:
        df = df.groupBy((F.col("value") % 8).alias("k")).count()
    w = df.writeStream.format("noop").option("checkpointLocation", "%s/q%d" % (base, i))
    if stateful:
        w = w.outputMode("update")
    return w.start()

progress = {}   # (query index, batchId) -> durationMs dict
failures = []
lock = threading.Lock()
qs = [start(i) for i in range(queries)]
t0 = time.time(); deadline = t0 + seconds
first_batch = {}
while time.time() < deadline:
    time.sleep(1.0)
    for i, q in enumerate(qs):
        try:
            if q.exception() is not None:
                failures.append("q%d: %s" % (i, str(q.exception())[:300]))
                qs[i] = start(i); continue
            for p in q.recentProgress:
                key = (i, p["batchId"])
                if key not in progress:
                    progress[key] = (p["durationMs"], p["timestamp"])
                    first_batch.setdefault(i, time.time())
        except Exception as e:
            failures.append("q%d poll: %s" % (i, str(e)[:200]))
measured = time.time() - t0
for q in qs:
    try: q.stop()
    except Exception: pass

keys = ["triggerExecution", "walCommit", "commitOffsets", "addBatch", "getBatch", "latestOffset", "queryPlanning"]
def stats(vals):
    if not vals: return None
    vals = sorted(vals); n = len(vals)
    return {"n": n, "mean": round(statistics.fmean(vals), 1), "p50": vals[n // 2], "p95": vals[min(n - 1, int(n * 0.95))], "max": vals[-1]}
per_key = {k: stats([d.get(k) for d, _ in progress.values() if d.get(k) is not None]) for k in keys}
ckpt = stats([(d.get("walCommit") or 0) + (d.get("commitOffsets") or 0) for d, _ in progress.values()])
batches = len(progress)
per_query = {}
for (i, b) in progress: per_query[i] = per_query.get(i, 0) + 1
iostats = {}
try:
    for e in fs.getIOStatistics().counters().entrySet().toArray():
        k = e.getKey()
        if k.startswith("object_") or k in ("op_rename", "op_get_file_status", "op_exists", "op_create", "op_delete", "op_list_status", "op_mkdirs", "op_open"):
            iostats[k] = e.getValue()
except Exception as e:
    iostats = {"unavailable": type(e).__name__}
try:
    cs = fs.getContentSummary(HPath(base)); files, nbytes, dirs = cs.getFileCount(), cs.getLength(), cs.getDirectoryCount()
except Exception as e:
    files, nbytes, dirs = -1, -1, -1
result = {"label": label, "checkpoint": base, "fileSystem": fs.getClass().getName(), "managerConf": manager_conf,
          "managerActual": manager_actual, "stateful": stateful, "queries": queries, "measuredSeconds": round(measured, 1),
          "batches": batches, "batchesPerSecondTotal": round(batches / measured, 2), "batchesPerQuery": per_query,
          "durationMs": per_key, "checkpointCommitMs(walCommit+commitOffsets)": ckpt,
          "checkpointFiles": files, "checkpointDirs": dirs, "checkpointBytes": nbytes, "queryFailures": len(failures), "failures": failures[:5], "driverFsIoStatistics": iostats}
print("RESULT_JSON " + json.dumps(result), flush=True)
spark.stop()

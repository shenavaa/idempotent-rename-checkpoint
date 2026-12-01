# idempotent-rename-checkpoint 0.1.0

A Structured Streaming `CheckpointFileManager` that tolerates lost replies to RENAME on
filesystems that do not keep a persistent reply cache.

## Target filesystem

The manager is written for a shared filesystem (typically NFS 4.1) with these characteristics:

1. **A RENAME can take effect while its reply is lost.** The server applies the rename, the reply
   is dropped (reconnect, load shedding, NFS4ERR_DELAY), and the client retransmits. Because the
   server keeps no persistent reply cache, the retransmission finds no source file and fails with
   "file not found", even though the rename succeeded.
2. **Inode numbers are readable from the mount** (`unix:ino`), so a client can tell whether the
   destination it sees is the file it wrote.
3. **A rename within one directory is atomic** from the caller's point of view.

If inode numbers cannot be read, the manager behaves exactly like Spark's default manager.

## The problem

Spark writes each checkpoint file (offsets, commits, metadata, state store files, sink and source
logs) as "write a temp file, then rename it into place". On a filesystem with the first
characteristic above, a lost reply fails the micro-batch, and the query stops.

## What this library does

`IdempotentRenameCheckpointFileManager` is a drop-in replacement for Spark's default checkpoint
file manager. Before a rename it records the temp file's inode. If the rename then reports failure,
and the source is gone and the destination has that same inode, the rename is reported as
successful. Every other failure is rethrown unchanged, so genuine errors still fail the query.

It handles the same write paths as the stock manager: `HDFSMetadataLog` (offsets, commits, sink and
source logs), `StreamMetadata`, the HDFS and RocksDB state stores (including changelog
checkpointing), and the state schema file.

It does not cover `RDD.checkpoint()` (Spark's task retry recovers), DStream checkpoints, event logs,
or the batch output commit protocol. These rename files outside the checkpoint manager.

## Requirements

- Spark 3.5.x (tested with 3.5.1 from Maven Central and with Spark 3.5.8-amzn-0 from EMR 7.14)
- Java 17
- Checkpoint directory on a filesystem with the characteristics above, or any local path

## Use it

Add the jar to the Spark application, and set the configuration:

```
spark.sql.streaming.checkpointFileManagerClass=com.example.idempotentfs.spark.IdempotentRenameCheckpointFileManager
```

Example with spark-submit, for your own application jar:

```
spark-submit \
  --jars idempotent-rename-checkpoint-0.1.0.jar \
  --conf spark.sql.streaming.checkpointFileManagerClass=com.example.idempotentfs.spark.IdempotentRenameCheckpointFileManager \
  --class com.yourcompany.YourStreamingApp your-streaming-app.jar
```

On EMR, make the jar available to the driver and executors (for example copy it to
`/usr/lib/spark/jars` with a bootstrap action, or pass it with `--jars` from S3), and set the same
property in the Spark configuration.

## Sample application

`com.example.idempotentfs.spark.example.CheckpointDemo` runs a streaming query (rate source to Parquet)
with the new manager, so you can see it working:

```
spark-submit --class com.example.idempotentfs.spark.example.CheckpointDemo \
  idempotent-rename-checkpoint-0.1.0.jar /mnt/shared/demo/checkpoint /mnt/shared/demo/output 300
```

Arguments: checkpoint directory, output directory, and optionally a run time in seconds. Without
the last argument it runs until stopped. It exits with status 1 if the query fails.

Run it twice with the same checkpoint directory to see a restart: the second run resumes from the
last committed batch.

## Build

Requires Maven 3.8+ and JDK 17:

```
mvn -B clean package          # runs the tests and builds target/idempotent-rename-checkpoint-0.1.0.jar
mvn -B clean package -DskipTests
```

The jar includes the manager and the sample application. Spark is not bundled (it is `provided`).

## Tests

`mvn test` runs the full suite against upstream Spark 3.5.1. It simulates lost RENAME replies in a Hadoop
file system wrapper on local disk, and cover:

- each checkpoint file type with real streaming queries (metadata, offsets, commits, HDFS state
  delta/snapshot/schema, RocksDB zip and changelog, file sink and source logs), checking exact
  results after restarts and that no temp files remain;
- a random soak across six query shapes and two file systems;
- edge cases: a rename that really failed still fails, a file replaced by another writer is not
  claimed, racing writers, lost delete replies, concurrent writes;
- the list of Spark code paths that write checkpoints (bytecode scan), which fails if a Spark
  upgrade adds a path the tests do not cover.

Tests run on local disk. They simulate the fault; they do not prove behaviour on a real shared
filesystem. Validate on your own mount (see below) before relying on it in production.

## Validating on your mount

To check the fix on your own mount, run the sample application with the stock manager and with this
one, and compare. A stock-manager run is expected to fail when replies are lost; this manager should
not. Lost replies only occur when the connection is disrupted, so a test on a healthy mount proves
nothing by itself.

## Limitations

- Protects Structured Streaming checkpoints only. Not `RDD.checkpoint()`, DStreams, or batch output
  commits.
- Relies on the inode of the temp file being readable on the mount (`unix:ino`). If it is not, the
  manager behaves exactly like Spark's default manager.
- Only the rename is made idempotent. Writes that fail for other reasons still fail the query.
- Tested with Spark 3.5.x only.

## Files

- `src/main/java/com/example/idempotentfs/spark/IdempotentRenameCheckpointFileManager.java`: the manager
- `src/main/java/com/example/idempotentfs/spark/example/CheckpointDemo.java`: sample application
- `src/test/java/...`: unit and integration tests (fault simulation, Spark write-path guard)
- `scripts/`: helper scripts

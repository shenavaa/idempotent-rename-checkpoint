<!-- SPDX-License-Identifier: MIT-0 -->

# idempotent-rename-checkpoint 0.1.1-SNAPSHOT

A Structured Streaming `CheckpointFileManager` that tolerates lost replies to RENAME on
filesystems that do not keep a persistent reply cache. This is an evaluation build, not a
supported production release.

## License

The project's source, tests, scripts, build files and documentation are licensed under
[MIT No Attribution (MIT-0)](LICENSE). The runtime and pilot jars include the same text at
`META-INF/LICENSE`. Spark, Hadoop and other third-party dependencies retain their own licenses.

## Target filesystem

The manager is written for a shared filesystem (typically NFS 4.1) with these characteristics:

1. **A RENAME can take effect while its reply is lost.** The server applies the rename, the reply
   is dropped (reconnect, load shedding, NFS4ERR_DELAY), and the client retransmits. Because the
   server keeps no persistent reply cache, the retransmission finds no source file and fails with
   "file not found", even though the rename succeeded.
2. **Inode numbers are readable from the mount** (`unix:ino`), so a client can tell whether the
   destination it sees is the file it wrote.
3. **Same-directory file rename is atomic, and exclusive file creation works across clients.**
   Driver and executors must see the same POSIX mount at the same path, use the same filename
   spelling, and have permission to create, rename and unlink files. Hadoop's local paths must
   map directly to that mount. Validate exclusive create and unlink across clients too: the
   reservation cannot fence a filesystem replay that removes a later owner's marker.
4. **Only one live streaming query owns a checkpoint.** Do not share it with another query, a
   cleanup tool, or a mixture of managers during deployment or rollback. The manager rejects
   filesystems without a recognized local backing instead of attempting this protocol on a remote
   Hadoop filesystem or object store. Leave Spark's existing manager in place for those paths.

## The problem

Spark writes each checkpoint file (offsets, commits, metadata, state store files, sink and source
logs) as "write a temp file, then rename it into place". On a filesystem with the first
characteristic above, a lost reply fails the micro-batch, and the query stops.

Lost replies are not specific to RENAME; what differs is whether the retransmission can still
succeed. A reply may be lost for any call, so what matters is what the retry then sees:

| Call | Retransmission after the server applied it | Breaks a query |
|---|---|---|
| `RENAME` | source is gone: ENOENT | **yes**, reported as a failed write |
| `LINK` (reservation) | name is taken: EEXIST | **yes**, looks like another writer |
| `UNLINK` (release, cleanup) | name is gone: ENOENT | no, absence is the intended result |
| `CREATE`/`WRITE` of a temp file | writer-private UUID name, safe to redo | no |
| `LOOKUP`, `GETATTR`, `READ`, `MKDIR` | same answer, or "already exists" | no |

So this library confirms the two calls whose retry cannot distinguish success from failure. Both
are made confirmable by inode identity rather than by retrying them. Spark's own checkpoint
deletes already tolerate a missing file, so a lost UNLINK reply needs no special handling.

## What this library does

The manager uses Hadoop's `FileSystem` API. Spark normally prefers its `FileContext` manager;
the two are **not** interchangeable on every filesystem. This manager reads the private temp
file's inode before renaming. On an I/O error or a `false` return, it checks that the source is gone
and the destination has that inode. If needed it refreshes directory lookups and checks again.
An existing file is not proof of a successful overwrite. Without inode evidence the write fails.

Some Hadoop filesystems return `false` instead of replacing an existing file. The one that matters
is Hive's `ProxyLocalFileSystem`, which Spark distributions built with Hive (Apache Spark 3.5.1
binaries, EMR 7.14) register for `file://`. Spark replaces a checkpoint file whenever a state
store commit is retried after its executor died, so on those distributions every such retry
would fail. When the rename returns `false`, the destination is an existing file, and both inodes
are unchanged, the manager repeats the rename one layer down, on the filesystem under the
wrapper, which is the mount's own atomic rename, and then moves the checksum itself. It logs this
once per JVM at INFO. A refusal from that layer too is a genuine failure and fails the write.

If Hadoop writes a `.crc` sidecar, recovery must also establish that the correct sidecar reached
the destination. When the temp file was known not to have a sidecar, a stale destination checksum
must be absent. If either step cannot be proved, `close()` fails rather than acknowledge a bad
checkpoint. The original I/O failure is retained in the exception chain; programming errors and
JVM errors are not treated as rename replies. Confirmed recoveries log a WARN with the cause.

It handles the same write paths as the stock manager: `HDFSMetadataLog` (offsets, commits, sink and
source logs), `StreamMetadata`, the HDFS and RocksDB state stores (including changelog
checkpointing), and the state schema file.

It does not cover `RDD.checkpoint()` (Spark's task retry recovers), DStream checkpoints, event logs,
or the batch output commit protocol. These rename files outside the checkpoint manager.

## Requirements

- Built against upstream Spark 3.5.1, Scala 2.12. Re-test on the precise Spark/Hadoop distribution
  being deployed: this extension uses Spark implementation classes, not a stable cross-version API.
- Java 17
- A checkpoint directory on the shared mount described above (local disk is sufficient for tests)
- For automatic recovery after a crashed writer: an NFSv4 mount, or a filesystem mounted by a
  single host. Elsewhere a crashed writer's reservation has to be removed by an operator.

## Use it

Add the jar to the Spark application, and set the configuration:

```
spark.sql.streaming.checkpointFileManagerClass=com.example.idempotentfs.spark.IdempotentRenameCheckpointFileManager
```

Example with spark-submit, for your own application jar:

```
spark-submit \
  --jars idempotent-rename-checkpoint-0.1.1-SNAPSHOT.jar \
  --conf spark.sql.streaming.checkpointFileManagerClass=com.example.idempotentfs.spark.IdempotentRenameCheckpointFileManager \
  --class com.yourcompany.YourStreamingApp your-streaming-app.jar
```

Scope this setting to the application under test. Make the same jar available to the driver and
all executors; do not set a cluster-wide default for unrelated applications.

## Sample application

`com.example.idempotentfs.spark.example.CheckpointDemo` runs a streaming query (rate source to Parquet)
with the new manager, so you can see it working:

```
spark-submit --class com.example.idempotentfs.spark.example.CheckpointDemo \
  idempotent-rename-checkpoint-0.1.1-SNAPSHOT.jar /mnt/shared/demo/checkpoint /mnt/shared/demo/output 300
```

Arguments: checkpoint directory, output directory, and optionally a run time in seconds. Without
the last argument it runs until stopped. It exits with status 1 if the query fails.

Run it twice with the same checkpoint directory to see a restart: the second run resumes from the
last committed batch.

## Build

Requires Maven 3.8+ and JDK 17:

```
mvn -B clean package          # runs the tests and builds target/idempotent-rename-checkpoint-0.1.1-SNAPSHOT.jar
```

The main jar includes the manager and the sample application. A separate `-pilot.jar` contains
the multi-client validation code; do **not** install it in production. Spark is not bundled.

### Publish to GitHub Packages (Maven)

Open **Actions → Publish Maven package → Run workflow**, select **main**, and choose a mode:

- **`verify`** (default): run all tests, check the two JARs and their license, and save the JARs,
  POM and checksums as a short-lived Actions artifact. Nothing is sent to the Maven registry.
- **`publish`**: after the same checks, deploy those exact JARs and POM to
  `https://maven.pkg.github.com/shenavaa/idempotent-rename-checkpoint`. Only `main` can publish;
  pushes and pull requests do not trigger this workflow. Complete the [release checklist](RELEASE-CHECKLIST.md) first.

The version is the literal project version in `pom.xml`: currently **`0.1.1-SNAPSHOT`**. For a
numbered release, first commit an unused non-snapshot version on `main` and update matching
examples/launchers. Run the workflow once for that release version. You can also start it with:

```sh
gh workflow run publish-maven.yml --repo shenavaa/idempotent-rename-checkpoint --ref main -f mode=publish
```

Publishing requires repository write access and Actions policies that allow `packages: write`.
The workflow uses GitHub's built-in `GITHUB_TOKEN`; do not add a personal token to the project.
After a successful publish, look under the repository's **Packages**. The Maven coordinate is
`com.example.idempotentfs:idempotent-rename-checkpoint:0.1.1-SNAPSHOT`; omit the classifier
for the runtime JAR, or use `pilot` for the validation JAR. To consume from Maven, add the above
repository URL, enable snapshots for `-SNAPSHOT` versions, and [configure read credentials](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-apache-maven-registry)
(`read:packages` on a classic token for a local client, even for a public Maven package).

Builds `20261202.030519-1` and `20261203.004359-2` of `0.1.1-SNAPSHOT` predate dead-owner takeover
and the overwrite fix described under "What this library does". On a Spark distribution with Hive
they fail every retried state store commit. Maven resolves the newest build of a snapshot; run it
with `-U` if an older build is cached locally.

## Tests

`mvn test` runs the full suite against upstream Spark 3.5.1. It simulates lost RENAME replies in a Hadoop
file system wrapper on local disk, and covers:

- each checkpoint file type with real streaming queries (metadata, offsets, commits, HDFS state
  delta/snapshot/schema, RocksDB zip and changelog, file sink and source logs), checking exact
  results after restarts and that no temp files remain;
- a random soak across six query shapes and two file systems;
- overwriting an existing checkpoint file through a filesystem that declines to replace it (the
  behaviour of Hive's `ProxyLocalFileSystem`), and through whatever class the classpath resolves
  `file://` to;
- fault cases: rejected overwrites, failed checksum repair, ambiguous replies, competing writers,
  lost delete replies, lost reservation LINK/UNLINK replies, dead-owner takeover (same query only;
  live, foreign, anonymous, legacy and unlockable owners all refused; untrusted filesystem types
  refused; racing takers serialized; a real killed process; contention inside the owner's own JVM
  not making it look dead to other processes; a writer whose reservation was taken over failing
  without removing the new owner's marker), and the difference between an I/O error and a
  programming error;
- the list of Spark code paths that write checkpoints (bytecode scan), which fails if a Spark
  upgrade adds a path the tests do not cover.

Tests run on local disk. They simulate the fault; they do not prove behaviour on a real shared
filesystem. Validate on your own mount (see below) before relying on it in production.

This project's own test classpath has no Hive jar, so `file://` resolves to Hadoop's
`LocalFileSystem` there. The overwrite failure described above was invisible to `mvn test` and
only appeared on a real cluster. Run the tests against your distribution's jars as well.

### Run the tests against your distribution's jars

From the project root (the tests write under `target/`), after `mvn -B clean package`:

```sh
SPARK_JARS=${SPARK_JARS:-/usr/lib/spark/jars}      # the distribution's jar directory
REPO=${REPO:-$HOME/.m2/repository}                 # where Maven put JUnit
opens=$(grep -oE -- '--add-opens=[^ <]+' pom.xml | tr '\n' ' ')
junit="$REPO/junit/junit/4.13.2/junit-4.13.2.jar:$REPO/org/hamcrest/hamcrest-core/1.3/hamcrest-core-1.3.jar"
tests=$(cd target/test-classes && find . -name '*Test.class' ! -name '*$*' \
  ! -name CheckpointFileManagerContractTest.class | sed 's|^\./||; s|\.class$||; s|/|.|g')
java ${TEST_OPTS:-} $opens -cp "target/classes:target/test-classes:$junit:$SPARK_JARS/*" \
  org.junit.runner.JUnitCore $tests
```

The classes are compiled against upstream Spark 3.5.1 and run against the distribution's jars.
With the EMR 7.14 jars (Spark 3.5.8-amzn-0, Hadoop 3.4.2-amzn-2, hive-exec 2.3.9-amzn-4) all 115
tests pass when
`TEST_OPTS=-Dcheckpoint.test.batchCommitRenameCaller=org.apache.spark.internal.io.CommitProtocolUtils`
is set: EMR moved the batch output commit's rename into that class, and without the property the
write-site guard reports it, which is what that guard is for.

### What was run on Amazon EFS

Two EC2 hosts (Amazon Linux 2023, NFSv4.1) mounting one EFS filesystem, and a Spark 3.5.1
standalone cluster on them (driver and one worker on host A, one worker on host B), four stateful
queries per run with the checkpoint on the mount. One run of each on 2026-12-03, unless another
date is given:

| Scenario | Result |
|---|---|
| Holder killed with `kill -9` on A; B tries as the same query, then as another query | refused while alive; other query refused after death; same query took over |
| `MULTI-CLIENT-PILOT.md`, all stages, two hosts | pass; the restart on B took over the reservation of the JVM halted on A |
| A cut off from the mount target while holding; B polls as the same query (twice) | refused until 79 s and 85 s after the cut, then took over; A's process was alive throughout |
| A cut off by dropping its packets, its rename issued just after the cut; B retries as the same query (twice, 2026-12-04) | B refused until 86 s after the cut, then took over and published; once A was reconnected its rename was applied and replaced B's file; both writers reported success |
| Same, but A reconnected after 25 s (2026-12-04) | A's rename was applied; B was refused throughout and then failed with "Checkpoint already exists" |
| No faults, 150 s | 0 query failures, results exact, nothing left behind |
| 8 executor kills (`kill -9`) in 260 s | 0 query failures, results exact, 2 state file reservations taken over |
| Same, before the overwrite fix above | 110 query failures; the queries could not get past the first retried state commit |
| Driver killed 5 times at arbitrary moments, same queries restarted | 0 query failures, results exact |
| Driver killed 16 times just after a reservation appeared, same queries restarted | 0 query failures, results exact; see below for what the kills left |

In the first cut-off scenario the old writer, once reconnected, found its lock gone (`Stale file
handle` writing through it) and failed its close without touching the new owner's marker. That
was observed once, while the new owner still held the reservation.

In the 2026-12-04 runs the cut-off writer issued its rename just after the cut. Its packets were
dropped, so the request stayed queued in its NFS client and first reached the server after the
reconnection. Both times the restart on B took over 86 s after the cut and published the file. A
was reconnected 106 s and 115 s after the cut. Its queued rename then succeeded, 5 s and 12 s
later, and replaced the file B had published 25 s and 41 s earlier. B had released its
reservation by then, so A found no marker, logged the "released although the unlink failed" WARN
and reported its write as successful. Afterwards the file and its checksum matched each other and
were A's. So on EFS a rename from a client whose locks the server has already released **is
applied** when that client is reconnected, and this library does not prevent it; see "If a
checkpoint is reserved". A rename that reached the server before the cut and lost only its reply
was not tried in this scenario.

None of the 16 timed driver kills landed between taking a reservation and the rename; all landed
after the rename. In six of them the published file was then deleted by hand, with everything
stopped, to create a dead driver's reservation on an unpublished file; the restarted driver took
over five (the sixth driver had already released). Only the pilot's halted JVM produced that
state without such help.

Real lost replies were produced on EFS by dropping replies on the network between the client and
the mount target and then resetting the connection, about every 6 s, while 16 threads wrote
checkpoint files. On the current build, on 2026-12-04, with Hive's `ProxyLocalFileSystem` on the
classpath:

| Manager and workload | Time | Writes reported successful | Reported failed although applied | Logged by this manager |
|---|---|---|---|---|
| Stock Spark, create then delete | 150 s | 2,785 | 2, and 1 other failed write | |
| This manager, create then delete (two hosts) | 540 s | 5,401 | 0 | 12 rename, 3 link and 4 unlink recoveries |
| This manager, replacing four files per thread, each read back | 300 s | 3,134, none with wrong content | 0 | 3 rename, 3 checksum rename, 3 link and 2 unlink recoveries |
| This manager, same, writer killed 4 times and restarted as the same query (two hosts) | 2 × 140 s | 1,669 in the last 60 s; no write refused, failed or wrong in any round | 0 | 31 reservations taken over; 1 rename, 3 checksum rename and 3 link recoveries |

An earlier build gave the same picture on 2026-12-03: stock Spark 3 of 3,513 writes, this manager
none of 7,942.

In the faulted runs without kills this manager also logged, six times, that a claim it had just
created was already locked. Such a claim records `lock=none`, so its reservation would not be
taken over if that writer died. The cause was not determined.

Not run under faults: RocksDB state on a cluster, YARN, Kubernetes (the benchmark below ran on
EMR on EKS, without faults and on an earlier build), any single run longer than five minutes, and
the failure of a whole host.

## Validating on your mount

The [multi-client pilot](MULTI-CLIENT-PILOT.md) exercises contention, an interrupted writer,
verified restart on another client, and rollback. It also has a local two-process rehearsal.

1. Use a non-production mount, disposable checkpoint and sink, and a finite input with known
   results. Run the same workload with the stock manager on a **separate** checkpoint as a control.
2. With this manager, exercise lost replies in an approved test environment. Confirm a recovery
   WARN, then stop and restart the query from its checkpoint. Compare the actual output, committed
   offsets and, for stateful jobs, state/aggregates against the control. Merely staying up is not
   an integrity check. Also measure batch latency: extra filesystem operations are not free.
3. Test rollback: stop the query and wait for its writers to exit, remove the manager override
   and jar, and resume with the stock manager. Verify the next committed batch and output.
   Do not roll back over an unresolved checksum or reservation error; reconcile or restore a
   known-good checkpoint and sink together first. Keep backups until the comparison passes.

### If a checkpoint is reserved

For a local mount the manager reserves each destination with one hidden sibling,
`.checkpoint-rename-<SHA-256 of the UTF-8 filename>.lock`. It holds this reservation through the
data and checksum operations. Reserve the `.checkpoint-rename-` prefix for the manager. A
competing close fails as *busy*, not as an already committed batch.

The reservation is a **hard link** to the writer's own `.checkpoint-rename-<hash>.<uuid>.claim`
file, not an empty marker, because LINK and UNLINK lose their replies exactly as RENAME does. The
link makes the reservation carry the claim's inode, so a writer can tell its own unacknowledged
LINK (continue as owner) from another writer's live reservation (busy), and can confirm a release
whose UNLINK reply was lost instead of reporting a write that already succeeded as failed. Both
names belong to one reservation; treat them as a pair.

A crash, or a permissions error, can still leave a pair behind, and the next writer of that
filename (after a restart, the very next micro-batch) cannot proceed until it is resolved. The
manager resolves the common case itself. It applies no timeout of its own:

- Each claim records the Spark **query id** (persistent across restarts), the run id, host, pid and
  time, and the writer holds an exclusive advisory lock (`fcntl`) on its claim for as long as it
  holds the reservation. The filesystem, not this library, decides whether the owner is alive: a
  dead process loses its lock when the kernel closes its descriptors, and a client the server can
  no longer reach loses it when its NFSv4 lease expires. A paused writer on a reachable client
  keeps it.
- A writer that finds the name taken reads the holder's claim. It takes the reservation over
  **only** when the claim names the same query id as its own, records that a lock was held, and
  the lock can now be taken. The takeover runs while holding the dead owner's lock, so two
  restarts racing for one orphan cannot both win. It logs a WARN naming the dead owner.
- Everything else is refused as *busy*: a live owner, a claim from a different query, an empty or
  unreadable claim (including one written by a version of this manager before claims carried
  identity), a claim whose owner could not lock, a writer that has no Spark identity itself, or a
  filesystem whose locks are not known to be shared by all of its clients.

Inside a streaming query the manager reads the query id and run id from Spark, on the driver and
in every task. A writer outside a query has no identity and takes nothing over, unless both
`idempotentfs.checkpoint.queryId` and `idempotentfs.checkpoint.runId` are set in its Hadoop
configuration.

Locks are trusted only on NFSv4 (`nfs4`, which is what Amazon EFS mounts as) and on filesystems
that a single host mounts (ext4, xfs, tmpfs, overlay, APFS and similar). On NFSv3 a lock can be
local to one client (`nolock`, `local_lock`), so there, and on any unrecognized filesystem type,
every claim records `lock=none`, a WARN is logged once, and nothing is ever taken over.

**A free lock does not always mean a dead process.** The NFSv4 server may also release the locks
of a client it has not heard from for longer than its lease period (RFC 8881, section 8.4.3). If a
driver is cut off from the filesystem for that long and the query is restarted elsewhere, the
restart takes over while the first driver may still be running. This library cannot stop that
driver, and a rename it had already issued is applied when its host reaches the filesystem again,
replacing the restart's file. On EFS that happened in both runs that tried it (see "What was run
on Amazon EFS"). Spark has no fencing for two live drivers of one query either; before this
feature the reservation happened to block the restart in that case, and now it does not. The
cut-off writer checks the marker only after its rename. If another writer holds the marker, it
leaves it alone and fails its write. If the restart has already released it, the old writer finds
no marker and reports its write as successful. Make sure whatever restarts the query (YARN,
Kubernetes, a supervisor) has really stopped the old driver first.

Spark's own rule that one checkpoint has one live query is what makes a same-query takeover safe;
a different query on the same directory is a misconfiguration and stays blocked on purpose.

A killed writer can also leave files that block nothing. If it dies after its rename and before
its release, the `.lock` and `.claim` pair stays next to a file that was published; Spark does not
write an offsets or commits batch number twice, so nobody asks for that name again (a state store
file is the exception: a retried task rewrites it and takes the pair over). If it dies during its
release, a `.claim` with a single link stays. Neither is removed automatically, and Spark's
checkpoint cleanup does not know about them. In the EFS runs above, 16 of 21 driver kills left a
pair for a published file.

For a refused reservation, stop **all** users of that checkpoint, confirm no write or filesystem
request is still in flight, and read the `.claim` sibling sharing the marker's inode: it says who
held it and whether it was locked. Inspect the named data and `.crc` against the last known-good
batch. Back up the checkpoint before removing only a confirmed orphan pair. Never remove a marker
by age, clean them up with a wildcard, or remove one while writers are live. If unsure of the
data/CRC pair, restore a verified checkpoint rather than guessing.

### Restarting a query automatically

- Restart only after the old driver process has been seen to exit. A restart triggered by a
  missed heartbeat or a node marked lost can start while the old driver is still running on a
  host that cannot be reached, which is the case described above.
- After a process dies its lock is free at once and the restart is not delayed. After its host
  fails, a reservation it held for a file it had not yet published should be refused until the
  lease expires. Give the restart several attempts spread over at least two minutes; a single
  immediate retry can fail there. The delay was measured for a cut-off host (79 s to 86 s, four
  measurements); a failed host was not tested.
- Killed writers leave files behind that block nothing; see "If a checkpoint is reserved".

## Benchmark: EFS vs S3, and this manager's overhead

Measured on 2026-12-03 with `scripts/ss_checkpoint_bench.py` on EMR on EKS, release
`emr-7.14.0` (Spark 3.5.8-amzn-0), in us-east-1. Each job ran 8 concurrent Structured Streaming
queries (`rate-micro-batch`, 20 rows per batch, to the `noop` sink) for 600 s with the default
trigger, so one micro-batch starts as soon as the previous one commits and the batch rate is
bounded by checkpoint I/O. The stateful variant adds `groupBy().count()`, which also checkpoints an
HDFS-backed state store. One driver (2 cores, 3 GiB) and one executor (2 cores, 2 GiB) per job,
all in one availability zone. EFS: Regional, General Purpose, Elastic throughput, NFS 4.1
(`hard,noresvport,rsize=wsize=1 MiB`), mounted as a `ReadWriteMany` persistent volume. S3: `s3a://` through Hadoop's S3A connector. The EMR
release guide names S3A as the default EMR S3 connector from 7.10 onward, and all four S3 runs
resolved `s3a://` to `org.apache.hadoop.fs.s3a.S3AFileSystem` on EMR 7.14 (the EMR on EKS
documentation does not name a connector). Numbers are Spark's own `durationMs` from
`StreamingQueryProgress`; "commit" is `walCommit + commitOffsets`, the two atomic checkpoint writes
per batch. Two runs per cell where two values are shown.

| Checkpoint location, manager | Stateless commit p50 (ms) | Stateless batches/s per query | Stateful commit p50 (ms) | Stateful batch p50 (ms) |
|---|---|---|---|---|
| S3, Spark default (`FileContextBased…`) | 950 / 970 | 1.03 / 1.01 | 989 / 975 | 3623 / 3550 |
| EFS, Spark default (`FileContextBased…`) | 182 | 5.11 | 150 | 725 |
| EFS, Spark `FileSystemBased…` | 101 / 98 | 9.01 / 9.08 | 96 / 93 | 498 / 485 |
| EFS, **this manager** | 143 / 131 | 6.51 / 7.07 | 137 / 126 | 668 / 616 |

- EFS commits a batch roughly 7 to 9 times faster than S3 (about 100 ms against about 960 ms). With
  state, S3 is slower again because the state store commit is also a remote object write.
- This manager's overhead on EFS is 30 to 40 ms per micro-batch over Spark's `FileSystemBased`
  manager (the closest stock equivalent), about 15 to 20 ms per published file: the extra claim
  file, hard link, inode checks and unlink. It is still faster than Spark's default
  `FileContextBased` manager on the same mount. On a job with a trigger interval of seconds this is
  a few percent; on a job that is already commit-bound it is a 20 to 30 % lower batch rate.
- No query failed in any of the 14 runs, and no reservation file was left behind.
- These runs used the build before dead-owner takeover was added. That feature adds a lock, a
  small write and a flush of the claim file for every published file, so the overhead on EFS is
  expected to be higher than the figures above. It has not been re-measured.

**Cost.** Measured usage from CloudWatch (S3 request metrics filtered to the checkpoint prefix;
EFS `DataWriteIOBytes`, `MetadataWriteIOBytes`, `MetadataReadIOBytes` on an otherwise idle file
system) times the us-east-1 list prices from the AWS Price List API on the same day: S3
PUT $0.005 per 1,000, GET/HEAD $0.004 per 10,000, DELETE free; EFS Elastic throughput $0.06 per GB
written and $0.03 per GB read, where EFS documents that metadata writes are metered as writes and
metadata reads as reads, in 1 KiB increments after the first 4 KiB.

| | S3 (Spark default) | EFS, stock managers | EFS, this manager |
|---|---|---|---|
| Per micro-batch | 2.6 PUT, 1.3 GET, 26.8 HEAD, 2.5 DELETE | 153 KB data write, 75 KB metadata write, 129 KB metadata read | 152 KB data write, 113 KB metadata write, 137 KB metadata read |
| Request or throughput cost per 1 million micro-batches | **~$24** | **~$18** | **~$20** |

Most of the S3 cost is `HEAD` requests (existence checks, three quarters of them 404s), not the
data itself. EFS storage at rest is $0.30 per GB-month against $0.023 for S3, but a checkpoint is
small (0.6 to 1 MB per query here), so storage is a rounding error next to the per-batch I/O and
next to compute (about $0.04 per 10-minute job for these pods). This manager adds about 14 % to
EFS throughput charges, all of it metadata I/O.

These are one day's numbers from one small configuration, with 20-row batches that exaggerate
checkpoint cost relative to real work. Rerun the script on your own mount and bucket before
drawing conclusions for your workload; it prints a `RESULT_JSON` line with the full breakdown.

## Limitations

- Protects Structured Streaming checkpoints only. Not `RDD.checkpoint()`, DStreams, or batch output
  commits.
- A data file and its `.crc` are separate filesystem entries, not a transaction. A failure can
  leave data, a stale checksum, or a private temp file on disk. **A failed close is not proof that
  nothing changed.** Stop and inspect before resuming; do not delete the checksum to silence an error.
- The destination reservation coordinates cooperating writers only. It is not a distributed
  query lock, a fencing token, or an exactly-once guarantee for the sink. Dead-owner takeover
  trusts the filesystem's advisory locks, so it inherits their meaning: a free lock is a dead
  process or a client whose NFSv4 lease the server expired (see "If a checkpoint is reserved").
  A restart on another host after a *host* failure is refused as "alive" until that lease expires
  and must retry; the lease length is set by the server and is not stated on the Amazon EFS quotas
  page, which does state that locks are advisory and limited to 512 per file. On one EFS
  filesystem a cut-off holder was taken over 79 s to 86 s after it was cut off (four measurements;
  see "What was run on Amazon EFS", including what happened to the cut-off writer's rename).
- Reservations and claims left by killed writers for files that were already published are not
  cleaned up (see "If a checkpoint is reserved").
- Only ambiguous renames are recovered. Genuine failures, a filesystem that still declines
  replacement one layer below its wrapper, or an identity that cannot be established may stop a
  query instead of losing a write silently.

## Files

- `src/main/java/com/example/idempotentfs/spark/IdempotentRenameCheckpointFileManager.java`: the manager
- `src/main/java/com/example/idempotentfs/spark/CheckpointRenameGuard.java`: the destination
  reservation (claim, hard link, lock, dead-owner takeover)
- `src/main/java/com/example/idempotentfs/spark/example/CheckpointDemo.java`: sample application
- `src/test/java/...`: unit and integration tests (fault simulation, Spark write-path guard)
- `src/test/java/.../pilot/`: the multi-client pilot, packaged as the `-pilot.jar`
- `MULTI-CLIENT-PILOT.md`: how to run the pilot on two clients of your mount
- `RELEASE-CHECKLIST.md`: provenance checks before publishing
- `scripts/run-demo.sh`, `scripts/run-multi-client.sh`: launchers for the sample and the pilot
- `scripts/ss_checkpoint_bench.py`: the checkpoint benchmark
- `scripts/stage-maven-package.py`, `.github/workflows/publish-maven.yml`: verify and publish the
  two jars

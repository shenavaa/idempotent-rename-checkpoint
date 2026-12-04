<!-- SPDX-License-Identifier: MIT-0 -->

# Two-client checkpoint pilot

**Question:** Can client B distinguish a busy or interrupted write from a committed checkpoint, and
then resume the right Spark state from the shared mount? This is a disposable experiment, not a
repair tool. Never give it a live checkpoint; use an empty scratch **parent**. It allocates a new
`checkpoint-pilot-<uuid>` child and never cleans an existing run. Keep the artifacts for inspection.

## Build and place the tools

Use JDK 17 and run `mvn -B clean package` in the release repository. Keep both thin jars: the
normal `idempotent-rename-checkpoint-0.1.1-SNAPSHOT.jar` and the matching
`idempotent-rename-checkpoint-0.1.1-SNAPSHOT-pilot.jar`. The pilot's fault injection and deliberate
process exit are **only** in the classifier jar. Both jars include the [project license](LICENSE).
No cloud resources, firewall changes, root access, or SSH automation are required.

Use two independent Linux kernels (A and B), each running the same Spark 3.5 / Scala 2.12 build.
Mount the **same** non-production NFS filesystem at the **same absolute path** with the permissions
the workload needs; run under the same UID or compatible permissions. Supply the script and the
same two jars on both hosts. On each host, set `PILOT` to the absolute path of
`scripts/run-multi-client.sh`. It uses `spark-submit --master local[2] --deploy-mode client` so
each driver's filesystem operations actually run on its chosen host. It defaults to jars in the
adjacent project's `target/`; use `PILOT_MANAGER_JAR` and `PILOT_JAR` for other locations.
Set `SPARK_SUBMIT` if the binary isn't on `PATH`. Alternatively, set `PILOT_SPARK_CLASSPATH` to
the Spark distribution's full jar classpath (e.g. `"$SPARK_HOME/jars/*"`) to use Java directly.

## Run on the shared mount

1. **A: initialize.** Pick an existing scratch parent; `init` prints the newly allocated run's
   canonical path. Set `RUN` to **that exact path on both clients**. Do not copy the directory.

   ```sh
   RUN=$("$PILOT" init /mnt/shared/pilot-scratch)
   printf '%s\n' "$RUN"
   ```

2. **Start concurrently.** In terminal A run `"$PILOT" owner "$RUN"`; in terminal B run
   `"$PILOT" peer "$RUN"`. Each is a separate JVM. They exchange fresh evidence on the mount and
   reject the same Linux boot ID, a non-NFS filesystem, or mismatched jars/runtimes/paths. Start
   the peer before the synchronization timeout (`PILOT_TIMEOUT_SECONDS`, default 180, range 1–1800).
   Wait for **both** commands to exit successfully. A checksummed data rename really executes;
   the pilot then simulates losing its acknowledgement. While A is paused before checksum repair,
   B must be rejected as **busy** on that name, yet publish a sibling. After A finishes, B checks
   the data through Hadoop and requires an ordinary committed-file conflict. A also seeds real
   Spark keyed state on a separate checkpoint. There are never two live queries on that checkpoint.

3. **A: interrupt; B: inspect.** Run `"$PILOT" interrupt "$RUN"` on A. Its *own disposable JVM*
   halts with code 73 inside the data rename for `offsets/1`, with the actual reservation held and
   before publishing the offset. The launcher requires both that exit code and the phase signal.
   Only after it returns successfully, run `"$PILOT" inspect "$RUN"` on B. A pass at this stage
   means B found the intended orphan and, writing as a *different* query, could **not** publish
   over it even though the owner is dead. It does not mean recovery is complete. The reservation
   is deliberately left in place: both the `.lock` marker and the halted owner's `.claim` file that
   shares its inode and names the seed query.

4. **Manual checkpoint.** Wait for A and B's previous commands to exit. Verify no other process,
   query, maintenance job or filesystem request can still write this run. Back up its checkpoint
   **and sink evidence**. Review the printed marker path, the claim's recorded owner (query id,
   run id, host, pid, `lock=fcntl`), the last committed batch, and the unpublished next offset. If
   anything is uncertain, **stop here**.

5. **B: reconcile and resume; A: roll back.** Only after the previous step and only for this pilot,
   use the UUID from `inspect`. Reconciliation is read-only: it rechecks the saved state and that
   the halted owner's claim names the seed query and recorded a lock. It deletes nothing. `resume`
   then restarts the **same** query on the still-reserved checkpoint and must take the reservation
   over by itself (the halted JVM's lock died with it), logging `Took over checkpoint reservation`,
   and commit batch 1. A pass here is the automatic recovery working end to end on your mount.
   This needs an NFSv4 mount (`filesystem.type=nfs4` in the report). On NFSv3 the manager records
   `lock=none` by design, so `reconcile` stops with "recorded no lock" and the orphan has to be
   removed by hand as described in the README.

   ```sh
   # On B, set RUN_UUID to the value printed by inspect:
   "$PILOT" reconcile "$RUN" "$RUN_UUID"
   "$PILOT" resume "$RUN"
   # After B exits successfully, on A:
   "$PILOT" rollback "$RUN"
   cat "$RUN/report.properties"
   ```

   The final stage uses Spark's stock checkpoint manager on the **same** checkpoint. The pilot
   checks committed offsets, batch output and per-key state against known inputs; a query merely
   starting is not a pass. A complete report records client fingerprints, runtime versions, jar
   digests, mode, phase checks, and elapsed times (including coordination, not a throughput
   benchmark). The immutable sink snapshots are `stream/sink/batch-{0,1,2}.tsv`. Each batch adds
   20 values; the five key counts must each be 4, then 8, then 12, with the correct sums, not just
   the correct total number of rows. Retain the report, each client's stdout/stderr and any failed
   run directory. On a timeout, bad phase, or unexpected crash, do not clear controls or infer a
   pass. Start with a new run once the cause is understood.

## Rehearse without a mount

```sh
scratch=$(mktemp -d)
"$PILOT" rehearse "$scratch"
```

This launches independent local processes in the same order, including the real JVM exit. It
keeps per-stage logs and marks `report.properties` as
`mode=local-process-rehearsal`; this **does not validate two kernel caches or NFS**. In either mode,
the lost reply is injected at Hadoop's rename boundary, not by dropping packets. A mounted pass
does not prove server-side replay behavior, exactly-once delivery for other sinks, or production
performance. Re-run on the target client/kernel, mount options, Spark build and access policy.

The mounted sequence passed on Amazon EFS (NFSv4.1) with two EC2 hosts on 2026-12-03, reporting
`mode=two-linux-nfs-clients`. The README lists what else was run there and what was not.

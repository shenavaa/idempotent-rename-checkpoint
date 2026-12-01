#!/usr/bin/env bash
# SPDX-License-Identifier: MIT-0
# Independent processes; never SSH, change a mount, or manipulate network traffic.
set -euo pipefail
usage() {
  cat <<'EOF'
Usage: run-multi-client.sh init EXISTING_SCRATCH | rehearse EXISTING_SCRATCH
       run-multi-client.sh owner|peer|interrupt|inspect|resume|rollback RUN
       run-multi-client.sh reconcile RUN RUN_UUID
Mount pilot: run owner (A) and peer (B) concurrently. After both exit, run interrupt
(A), inspect (B), then STOP and review. Only after all writers are stopped and the
disposable checkpoint is backed up: reconcile (B), resume (B), rollback (A).
rehearse runs the same roles as separate local processes and marks the result as such.
Requires Java 17, both built jars, and Spark 3.5 / Scala 2.12. Use spark-submit on
PATH, SPARK_SUBMIT=/path/to/spark-submit, or PILOT_SPARK_CLASSPATH for direct Java.
EOF
}
die() { echo "$*" >&2; exit 2; }
case "${1:-}" in
  -h|--help) usage; exit 0 ;;
  reconcile) [[ $# == 3 ]] || { usage >&2; exit 2; } ;;
  init|rehearse|owner|peer|interrupt|inspect|resume|rollback) [[ $# == 2 ]] || { usage >&2; exit 2; } ;;
  *) usage >&2; exit 2 ;;
esac
cmd=$1; directory=$2
here=$(cd "$(dirname "$0")/.." && pwd)
manager=${PILOT_MANAGER_JAR:-$here/target/idempotent-rename-checkpoint-0.1.1-SNAPSHOT.jar}
pilot=${PILOT_JAR:-$here/target/idempotent-rename-checkpoint-0.1.1-SNAPSHOT-pilot.jar}
[[ -f $manager && -f $pilot ]] || die 'Missing manager/pilot JAR. Build with mvn -B clean package.'
class=com.example.idempotentfs.spark.pilot.MultiClientPilot
if [[ -n ${PILOT_SPARK_CLASSPATH:-} ]]; then
  java=${JAVA_HOME:+$JAVA_HOME/bin/}java
  jvm=(-Xmx1g)
  for module in java.lang java.lang.invoke java.lang.reflect java.io java.net java.nio java.util \
      java.util.concurrent java.util.concurrent.atomic sun.nio.ch sun.nio.cs sun.security.action sun.util.calendar; do
    jvm+=("--add-opens=java.base/$module=ALL-UNNAMED")
  done
  launch=("$java" "${jvm[@]}" -cp "$pilot:$manager:$PILOT_SPARK_CLASSPATH" "$class")
else
  submit=${SPARK_SUBMIT:-spark-submit}
  command -v "$submit" >/dev/null || die 'spark-submit not found; set SPARK_SUBMIT or PILOT_SPARK_CLASSPATH.'
  launch=("$submit" --master 'local[2]' --deploy-mode client --driver-memory 1g --jars "$manager" --class "$class" "$pilot")
fi
stage() { "${launch[@]}" "$@"; }
interrupt_writer() {
  local status=0
  stage crash "$1" || status=$?
  if [[ $status != 73 ]]; then
    echo "Writer exited $status (expected 73 at the pilot's offset rename). Do not reconcile." >&2
    return 1
  fi
  stage confirm-crash "$1" || return 1
}
run_logged() {
  local phase=$1 run=$2; shift 2
  if ! stage "$phase" "$run" "$@" >"$run/$phase.log" 2>&1; then
    tail -25 "$run/$phase.log" >&2; return 1
  fi
}
case "$cmd" in
  init) stage init "$directory" mounted ;;
  interrupt) interrupt_writer "$directory" ;;
  reconcile) stage reconcile "$directory" "$3" ;;
  rehearse)
    # The only automatically reconciled directory is allocated here, never supplied as a run.
    run=$(stage init "$directory" rehearsal)
    printf 'Local process rehearsal (not a mount validation): %s\n' "$run"
    stage owner "$run" >"$run/owner.log" 2>&1 & owner_pid=$!
    peer_status=0; owner_status=0
    stage peer "$run" >"$run/peer.log" 2>&1 || peer_status=$?
    wait "$owner_pid" || owner_status=$?
    if [[ $owner_status != 0 || $peer_status != 0 ]]; then
      tail -25 "$run/owner.log" "$run/peer.log" >&2; exit 1
    fi
    if ! interrupt_writer "$run" >"$run/interrupt.log" 2>&1; then tail -25 "$run/interrupt.log" >&2; exit 1; fi
    run_logged inspect "$run"
    uuid=${run##*/checkpoint-pilot-}
    run_logged reconcile "$run" "$uuid"
    run_logged resume "$run"
    run_logged rollback "$run"
    cat "$run/report.properties"
    ;;
  *) stage "$cmd" "$directory" ;;
esac

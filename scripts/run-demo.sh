#!/usr/bin/env bash
# SPDX-License-Identifier: MIT-0
# Runs the sample application with spark-submit.
# Usage: run-demo.sh <checkpointDir> <outputDir> [seconds]
set -euo pipefail
here="$(cd "$(dirname "$0")/.." && pwd)"
jar="${here}/target/idempotent-rename-checkpoint-0.1.1-SNAPSHOT.jar"
[ -f "$jar" ] || { echo "missing $jar; run: mvn -B clean package" >&2; exit 2; }
exec spark-submit \
  --conf spark.sql.streaming.checkpointFileManagerClass=com.example.idempotentfs.spark.IdempotentRenameCheckpointFileManager \
  --class com.example.idempotentfs.spark.example.CheckpointDemo \
  "$jar" "$@"

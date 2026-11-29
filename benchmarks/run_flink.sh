#!/usr/bin/env bash
# Phase 8 — Flink-only sweep (workers 2 + 3).
# Use this after the main sweep when Flink rows need re-running.
#
# Hard-restarts the Flink cluster before each worker count so there's no
# stale JobManager state carrying over between runs — the thing that
# silently broke flink/2 and flink/3 the first time around.

set -euo pipefail
cd "$(dirname "$0")/.."

PY=".conda-env/python.exe"

restart_flink() {
  local n=$1
  echo "  restarting flink cluster with $n taskmanagers..."
  docker compose -f docker-compose.flink.yml --profile scale down
  sleep 3
  local services=("flink-jobmanager")
  for i in $(seq 1 "$n"); do
    services+=("flink-taskmanager-$i")
  done
  docker compose -f docker-compose.flink.yml up -d "${services[@]}"
  sleep 25  # let JM + TMs register
}

# Tear down spark so it isn't eating CPU during flink measurements
docker compose -f docker-compose.spark.yml --profile scale down 2>/dev/null || true

for n_workers in 2 3; do
  echo
  echo "============================================================"
  echo "   flink / $n_workers workers"
  echo "============================================================"
  restart_flink "$n_workers"

  "$PY" benchmarks/benchmark.py --engine flink --metric throughput
  "$PY" benchmarks/benchmark.py --engine flink --metric latency --use-test-files --speed 5
done

echo
echo "Done. Check benchmarks/results.csv + benchmarks/flink-submit.log"

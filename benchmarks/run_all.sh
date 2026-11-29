#!/usr/bin/env bash
# Phase 8 — full benchmark sweep.
#
# For each engine ∈ {flink, spark} and workers ∈ {1, 2, 3}:
#   - scales the cluster
#   - measures throughput (full files, --speed max preload)
#   - measures latency   (test files, --speed 5x)
#
# Total wall time: ~90 min (6 throughput ~3 min each + 6 latency ~12 min each).
# Progress is logged to stdout; raw numbers accumulate in benchmarks/results.csv.
#
# Pre-requisite: Docker Desktop running + Kafka already up.
#   docker compose -f docker-compose.kafka.yml up -d
# Then from the project root:
#   bash benchmarks/run_all.sh

set -euo pipefail
cd "$(dirname "$0")/.."

PY=".conda-env/python.exe"

scale_flink() {
  local n=$1
  # Stop + remove the ones we don't want via compose (so project state agrees)
  for i in 1 2 3; do
    if [ "$i" -gt "$n" ]; then
      docker compose -f docker-compose.flink.yml stop "flink-taskmanager-$i" 2>/dev/null || true
      docker compose -f docker-compose.flink.yml rm -f "flink-taskmanager-$i" 2>/dev/null || true
    fi
  done
  # Start the ones we do want
  local services=("flink-jobmanager")
  for i in $(seq 1 "$n"); do
    services+=("flink-taskmanager-$i")
  done
  docker compose -f docker-compose.flink.yml up -d "${services[@]}"
}

scale_spark() {
  local n=$1
  for i in 1 2 3; do
    if [ "$i" -gt "$n" ]; then
      docker compose -f docker-compose.spark.yml stop "spark-worker-$i" 2>/dev/null || true
      docker compose -f docker-compose.spark.yml rm -f "spark-worker-$i" 2>/dev/null || true
    fi
  done
  local services=("spark-master" "spark-history-server")
  for i in $(seq 1 "$n"); do
    services+=("spark-worker-$i")
  done
  docker compose -f docker-compose.spark.yml up -d "${services[@]}"
}

tear_down() {
  # Tear down the OTHER engine so it doesn't steal CPU during measurements.
  local other=$1
  docker compose -f "docker-compose.${other}.yml" --profile scale down 2>/dev/null || true
}

for engine in flink spark; do
  other=$([ "$engine" = "flink" ] && echo "spark" || echo "flink")
  tear_down "$other"
  for n_workers in 1 2 3; do
    echo
    echo "============================================================"
    echo "   $engine  /  $n_workers workers"
    echo "============================================================"
    if [ "$engine" = "flink" ]; then
      scale_flink "$n_workers"
    else
      scale_spark "$n_workers"
    fi
    sleep 15  # give the cluster a moment to settle

    "$PY" benchmarks/benchmark.py --engine "$engine" --metric throughput
    "$PY" benchmarks/benchmark.py --engine "$engine" --metric latency --use-test-files --speed 5
  done
done

echo
echo "Done. See benchmarks/results.csv"

#!/usr/bin/env bash
# Dispatcher that runs a one-shot application container against the running cluster.
# Usage:
#   ./run.sh spark [args...]              submit a PySpark job (first arg is script path)
#   ./run.sh flink [args...]              submit a PyFlink job (first arg is script path)
#   ./run.sh shell {spark|flink}          drop into a bash shell in the submitter container
#
# The producer and consumer are plain Python scripts — run them on the host
# against the EXTERNAL Kafka listener at localhost:9092. See README.
#
# Examples:
#   ./run.sh spark /app/pollution.py --window tumbling --size 60s
#   ./run.sh flink /app/pollution.py --window sliding  --size 60s --slide 10s
set -euo pipefail
cd "$(dirname "$0")"

TARGET="${1:-}"; shift || true

case "$TARGET" in
  spark)
    docker compose -f docker-compose.spark-app.yml run --rm --service-ports spark-app "$@"
    ;;
  flink)
    docker compose -f docker-compose.flink-app.yml run --rm flink-app "$@"
    ;;
  shell)
    SVC="${1:-}"
    case "$SVC" in
      spark) docker compose -f docker-compose.spark-app.yml run --rm --entrypoint bash spark-app ;;
      flink) docker compose -f docker-compose.flink-app.yml run --rm --entrypoint bash flink-app ;;
      *) echo "Usage: ./run.sh shell {spark|flink}" >&2; exit 1 ;;
    esac
    ;;
  *)
    echo "Usage: ./run.sh {spark|flink|shell} [args...]" >&2
    exit 1
    ;;
esac

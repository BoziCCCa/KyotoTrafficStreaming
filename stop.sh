#!/usr/bin/env bash
# Stops everything. Data in Kafka is kept unless --purge is passed.
# Usage:
#   ./stop.sh            stop containers, keep volumes and the network
#   ./stop.sh --purge    also delete Kafka data, event logs and the network
set -euo pipefail
cd "$(dirname "$0")"

PURGE=0
[ "${1:-}" = "--purge" ] && PURGE=1

down() {
  local f="$1"; shift
  if [ -f "$f" ]; then
    if [ "$PURGE" -eq 1 ]; then
      docker compose -f "$f" --profile scale down -v "$@" 2>/dev/null \
        || docker compose -f "$f" down -v "$@"
    else
      docker compose -f "$f" --profile scale down "$@" 2>/dev/null \
        || docker compose -f "$f" down "$@"
    fi
  fi
}

down docker-compose.spark-app.yml
down docker-compose.flink-app.yml
down docker-compose.spark.yml
down docker-compose.flink.yml
down docker-compose.kafka.yml

if [ "$PURGE" -eq 1 ]; then
  docker network rm bigdata >/dev/null 2>&1 || true
  echo "Stopped. Volumes, event logs and the network were deleted."
else
  echo "Stopped. Volumes are kept."
fi

#!/usr/bin/env bash
# Starts Kafka plus the chosen processing cluster.
# Usage:
#   ./start.sh kafka                 Kafka + Kafka UI only
#   ./start.sh spark [1|2|3]         Kafka + Spark (default 2 workers)
#   ./start.sh flink [1|2|3]         Kafka + Flink (default 2 TaskManagers)
#   ./start.sh all   [1|2|3]         Kafka + Spark + Flink (same N for both)
set -euo pipefail
cd "$(dirname "$0")"

MODE="${1:-}"
N="${2:-2}"
case "$N" in 1|2|3) ;; *) echo "N must be 1, 2 or 3" >&2; exit 1 ;; esac

ensure_network() {
  docker network inspect bigdata >/dev/null 2>&1 || docker network create bigdata
}

start_kafka() {
  echo "Starting Kafka..."
  docker compose -f docker-compose.kafka.yml up -d
  echo "Waiting for Kafka to accept connections..."
  until docker exec kafka /opt/bitnami/kafka/bin/kafka-topics.sh \
          --bootstrap-server kafka:9094 --list >/dev/null 2>&1; do
    sleep 2
  done
}

start_spark() {
  echo "Starting Spark with $N worker(s)..."
  local services=(spark-master spark-history-server)
  for i in 1 2 3; do
    if [ "$i" -le "$N" ]; then
      services+=("spark-worker-$i")
    else
      docker rm -f "spark-worker-$i" >/dev/null 2>&1 || true
    fi
  done
  docker compose -f docker-compose.spark.yml up -d "${services[@]}"
}

start_flink() {
  echo "Building Flink image (first run only)..."
  docker compose -f docker-compose.flink.yml build flink-jobmanager
  echo "Starting Flink with $N TaskManager(s)..."
  local services=(flink-jobmanager)
  for i in 1 2 3; do
    if [ "$i" -le "$N" ]; then
      services+=("flink-taskmanager-$i")
    else
      docker rm -f "flink-taskmanager-$i" >/dev/null 2>&1 || true
    fi
  done
  docker compose -f docker-compose.flink.yml up -d "${services[@]}"
}

print_ready() {
  echo
  echo "Ready."
  echo "  Kafka UI         http://localhost:8090"
  echo "  Kafka (host)     localhost:9092"
  echo "  Kafka (docker)   kafka:9094"
  if [ "$1" = spark ] || [ "$1" = all ]; then
    echo "  Spark master     http://localhost:8080"
    echo "  Spark history    http://localhost:18081"
  fi
  if [ "$1" = flink ] || [ "$1" = all ]; then
    echo "  Flink JobMgr UI  http://localhost:8091"
  fi
}

ensure_network
case "$MODE" in
  kafka)
    start_kafka
    print_ready kafka
    ;;
  spark)
    start_kafka
    start_spark
    print_ready spark
    ;;
  flink)
    start_kafka
    start_flink
    print_ready flink
    ;;
  all)
    start_kafka
    start_spark
    start_flink
    print_ready all
    ;;
  *)
    echo "Usage: ./start.sh {kafka|spark [1|2|3]|flink [1|2|3]|all [1|2|3]}" >&2
    exit 1
    ;;
esac

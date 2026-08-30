#!/usr/bin/env bash
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"

echo "--- Python venv ---"
if [ -d ".venv" ]; then
  echo "present: $(.venv/bin/python3 --version 2>/dev/null)"
else
  echo "missing — run 'make venv'"
fi

echo ""
echo "--- Containers ---"
if command -v docker >/dev/null 2>&1; then
  docker compose ps 2>/dev/null
else
  echo "docker not found"
fi

echo ""
echo "--- Kafka topic ---"
if docker ps --filter "name=taxi_kafka" --filter "status=running" -q | grep -q .; then
  set -a; [ -f .env ] && source .env; set +a
  docker exec -i taxi_kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --describe --topic "${KAFKA_TOPIC:-taxi-trips-stream}" 2>/dev/null || echo "topic not created yet — run 'make infra-up'"
else
  echo "kafka not running — run 'make infra-up'"
fi

echo ""
echo "--- Postgres tables ---"
if docker ps --filter "name=taxi_stream_postgres" --filter "status=running" -q | grep -q .; then
  set -a; [ -f .env ] && source .env; set +a
  docker exec -i taxi_stream_postgres psql -U "${POSTGRES_USER:-taxi_admin}" -d "${POSTGRES_DB:-taxi_stream}" -c "\dt" 2>/dev/null \
    || echo "no tables yet — run 'make db-migrate'"
else
  echo "postgres not running — run 'make infra-up'"
fi

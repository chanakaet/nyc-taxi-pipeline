#!/usr/bin/env bash
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"
trap 'log "ERROR" "infra_up.sh failed at line $LINENO"' ERR

command -v docker >/dev/null 2>&1 || fail "docker not found — install Docker Desktop first"
[ -f ".env" ] || fail "No .env found — run 'make env' first"

log "INFO" "Starting Kafka (KRaft, single broker) + Postgres + Kafka UI + monitoring (Task 4)"
docker compose up -d kafka postgres kafka-ui kafka-exporter prometheus grafana

log "INFO" "Waiting for Kafka to report healthy..."
tries=0
until [ "$(docker inspect -f '{{.State.Health.Status}}' taxi_kafka 2>/dev/null)" = "healthy" ]; do
  tries=$((tries + 1))
  if [ "$tries" -gt 30 ]; then
    fail "Kafka did not become healthy in time — check 'docker compose logs kafka'"
  fi
  sleep 2
done
log "INFO" "Kafka is healthy"

log "INFO" "Waiting for Postgres to report healthy..."
tries=0
until [ "$(docker inspect -f '{{.State.Health.Status}}' taxi_stream_postgres 2>/dev/null)" = "healthy" ]; do
  tries=$((tries + 1))
  if [ "$tries" -gt 30 ]; then
    fail "Postgres did not become healthy in time — check 'docker compose logs postgres'"
  fi
  sleep 2
done
log "INFO" "Postgres is healthy"

log "INFO" "Creating/verifying the ${KAFKA_TOPIC:-taxi-trips-stream} topic"
docker compose up kafka-init

log "INFO" "Infra up."
log "INFO" "  Kafka UI:   http://localhost:${KAFKA_UI_PORT:-8090}"
log "INFO" "  Prometheus: http://localhost:${PROMETHEUS_PORT:-9090}"
log "INFO" "  Grafana:    http://localhost:${GRAFANA_PORT:-3001} (admin/admin) — 'NYC Taxi Streaming Pipeline' dashboard is pre-provisioned"
log "INFO" "Start 'make producer' and 'make consumer' (separate terminals) to see live data in Grafana"

#!/usr/bin/env bash
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"
trap 'log "ERROR" "db_up.sh failed at line $LINENO"' ERR

command -v docker >/dev/null 2>&1 || fail "docker not found. Install Docker Desktop / Docker Engine first."
docker compose version >/dev/null 2>&1 || fail "'docker compose' plugin not found (Docker Compose v2 is required)."

set -a
[ -f .env ] && source .env
set +a

log "INFO" "Starting PostgreSQL via docker compose"
docker compose up -d postgres

log "INFO" "Waiting for PostgreSQL to become healthy..."
attempts=0
until [ "$(docker inspect -f '{{.State.Health.Status}}' taxi_postgres 2>/dev/null)" = "healthy" ]; do
  attempts=$((attempts + 1))
  if [ "$attempts" -ge 30 ]; then
    fail "PostgreSQL did not become healthy in time. Check: docker compose logs postgres"
  fi
  sleep 2
done
log "INFO" "PostgreSQL healthy on port ${POSTGRES_PORT:-5432} (db: ${POSTGRES_DB:-taxi_dw})"

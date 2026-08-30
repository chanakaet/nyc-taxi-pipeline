#!/usr/bin/env bash
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"
trap 'log "ERROR" "db_migrate.sh failed at line $LINENO"' ERR

command -v docker >/dev/null 2>&1 || fail "docker not found. Install Docker Desktop / Docker Engine first."

set -a
[ -f .env ] && source .env
set +a

running=$(docker ps --filter "name=taxi_postgres" --filter "status=running" -q)
[ -n "$running" ] || fail "taxi_postgres is not running — run 'make db-up' first"

[ -f sql/schema.sql ] || fail "sql/schema.sql not found"

log "INFO" "Applying sql/schema.sql to ${POSTGRES_DB:-taxi_dw}"
docker exec -i taxi_postgres psql -v ON_ERROR_STOP=1 \
  -U "${POSTGRES_USER:-taxi_admin}" -d "${POSTGRES_DB:-taxi_dw}" \
  < sql/schema.sql | tee -a "$LOG_FILE"

log "INFO" "Schema applied. Tables now present:"
docker exec -i taxi_postgres psql -U "${POSTGRES_USER:-taxi_admin}" -d "${POSTGRES_DB:-taxi_dw}" -c '\dt' | tee -a "$LOG_FILE"

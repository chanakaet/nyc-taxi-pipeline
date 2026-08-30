#!/usr/bin/env bash
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"
trap 'log "ERROR" "db_migrate.sh failed at line $LINENO"' ERR

[ -f ".env" ] && set -a && source .env && set +a

log "INFO" "Applying sql/schema.sql to ${POSTGRES_DB:-taxi_stream}"
docker exec -i taxi_stream_postgres psql -U "${POSTGRES_USER:-taxi_admin}" -d "${POSTGRES_DB:-taxi_stream}" < sql/schema.sql
log "INFO" "Schema applied"

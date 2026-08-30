#!/usr/bin/env bash
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"
log "INFO" "Stopping Postgres"
docker compose down
log "INFO" "Stopped (data preserved in the pgdata volume)"

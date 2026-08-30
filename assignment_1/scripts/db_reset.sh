#!/usr/bin/env bash
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"

echo "This stops Postgres AND deletes the pgdata volume (all data is lost)."
read -r -p "Type 'yes' to continue: " confirm
if [ "$confirm" != "yes" ]; then
  log "INFO" "Aborted"
  exit 0
fi

log "INFO" "Stopping Postgres and removing its volume"
docker compose down -v
log "INFO" "Volume removed. Run 'make db-up db-migrate' to start fresh."

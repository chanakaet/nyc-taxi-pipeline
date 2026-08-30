#!/usr/bin/env bash
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"

log "INFO" "Stopping all containers (data volumes are kept)"
docker compose stop

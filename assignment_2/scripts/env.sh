#!/usr/bin/env bash
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"

if [ -f ".env" ]; then
  log "INFO" ".env already exists, leaving it as-is"
else
  cp .env.example .env
  log "INFO" ".env created from .env.example"
fi

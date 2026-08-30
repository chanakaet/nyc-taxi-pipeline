#!/usr/bin/env bash
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"
trap 'log "ERROR" "install.sh failed at line $LINENO"' ERR

[ -d ".venv" ] || fail "No .venv/ found — run 'make venv' first"
# shellcheck disable=SC1091
source .venv/bin/activate

log "INFO" "Upgrading pip"
pip install --quiet --upgrade pip

log "INFO" "Installing requirements.txt"
pip install --quiet -r requirements.txt

log "INFO" "Dependencies installed: $(pip list --format=freeze | wc -l | tr -d ' ') packages"

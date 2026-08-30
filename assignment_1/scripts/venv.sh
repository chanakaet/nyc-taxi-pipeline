#!/usr/bin/env bash
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"
trap 'log "ERROR" "venv.sh failed at line $LINENO"' ERR

PYTHON_BIN="$(find_python)" || fail "No Python 3.10+ interpreter found (checked python3.13/3.12/3.11/3.10/python3). macOS: brew install python@3.11 | Ubuntu: sudo apt-get install -y python3.10 python3.10-venv"
log "INFO" "Using ${PYTHON_BIN} ($(${PYTHON_BIN} --version))"

if [ -d ".venv" ]; then
  log "INFO" "Virtual environment already exists at .venv/, reusing it"
else
  log "INFO" "Creating virtual environment at .venv/"
  "$PYTHON_BIN" -m venv .venv
  log "INFO" "Virtual environment created"
fi

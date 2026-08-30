#!/usr/bin/env bash
# ==============================================================================
# setup.sh — Assignment 1, Task 1 (Linux & Setup)
#
# Kept as the single entry point the brief asks for. All the actual logic now
# lives in the Makefile + scripts/ so each step can also be run on its own,
# e.g. `make download` to just re-pull data, or `make db-up` to just start
# Postgres. This wrapper just calls the equivalent make target.
#
# Usage:
#   ./setup.sh                    # same as: make setup
#   ./setup.sh --skip-download    # same as: make venv install env db-up
# ==============================================================================
set -euo pipefail
cd "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

command -v make >/dev/null 2>&1 || { echo "make not found. On Ubuntu: sudo apt-get install -y make | macOS: xcode-select --install"; exit 1; }

if [ "${1:-}" = "--skip-download" ]; then
  exec make venv install env db-up
else
  exec make setup
fi

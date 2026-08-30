#!/usr/bin/env bash
# Shared helpers sourced by every script in scripts/. Not run directly.
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_ROOT"

mkdir -p logs data/raw

_LOG_NAME="${LOG_NAME:-$(basename "${0:-script}" .sh)}"
LOG_FILE="logs/${_LOG_NAME}_$(date +%Y%m%d_%H%M%S).log"

log() {
  local level="$1"; shift
  local msg="[$(date '+%Y-%m-%d %H:%M:%S')] [${level}] $*"
  echo "$msg" | tee -a "$LOG_FILE"
}

fail() {
  log "ERROR" "$*"
  exit 1
}

# Prints the name of a usable Python 3.10+ binary on stdout, or returns 1.
# macOS often has an older 'python3' (system Python, 3.9) on PATH even when a
# newer interpreter is also installed, so check explicit version binaries first.
find_python() {
  local candidate ver major minor
  for candidate in python3.13 python3.12 python3.11 python3.10 python3; do
    if command -v "$candidate" >/dev/null 2>&1; then
      ver="$("$candidate" -c 'import sys; print("%d.%d" % sys.version_info[:2])' 2>/dev/null || echo "0.0")"
      major="${ver%%.*}"
      minor="${ver##*.}"
      if [ "$major" -eq 3 ] && [ "$minor" -ge 10 ]; then
        echo "$candidate"
        return 0
      fi
    fi
  done
  return 1
}

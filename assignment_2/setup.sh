#!/usr/bin/env bash
# Thin wrapper — the real logic lives in the Makefile / scripts/, so
# 'make setup', 'make infra-up', etc. and this script stay in sync by
# construction instead of by discipline.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
exec make setup

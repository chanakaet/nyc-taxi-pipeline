#!/usr/bin/env bash
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/common.sh"

echo "--- Python venv ---"
if [ -d ".venv" ]; then
  echo "present: $(.venv/bin/python3 --version 2>/dev/null)"
else
  echo "missing — run 'make venv'"
fi

echo ""
echo "--- Postgres (docker) ---"
if command -v docker >/dev/null 2>&1; then
  docker ps --filter "name=taxi_postgres" --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}' 2>/dev/null
else
  echo "docker not found"
fi

echo ""
echo "--- Star schema ---"
if command -v docker >/dev/null 2>&1 && docker ps --filter "name=taxi_postgres" --filter "status=running" -q | grep -q .; then
  set -a; [ -f .env ] && source .env; set +a
  docker exec -i taxi_postgres psql -U "${POSTGRES_USER:-taxi_admin}" -d "${POSTGRES_DB:-taxi_dw}" -c "\dt" 2>/dev/null     || echo "no tables yet — run 'make db-migrate'"
else
  echo "postgres not running — run 'make db-up'"
fi

echo ""
echo "--- Downloaded data ---"
ls -lh data/raw/*.parquet 2>/dev/null || echo "no parquet files yet — run 'make download'"

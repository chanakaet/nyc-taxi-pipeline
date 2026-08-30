SHELL := /bin/bash
.DEFAULT_GOAL := help

.PHONY: help setup venv install env db-up db-down db-migrate db-reset download etl dashboard status psql logs audit-log clean

help: ## Show this help
	@echo "Assignment 1 — targets:"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  make %-10s %s\n", $$1, $$2}'

setup: venv install env db-up db-migrate download etl ## Full setup: venv + deps + postgres + schema + data download + ETL load
	@echo "[make] setup complete — run 'make status' to verify"

venv: ## Create the Python virtual environment only
	@bash scripts/venv.sh

install: venv ## Install requirements.txt into the venv
	@bash scripts/install.sh

env: ## Copy .env.example -> .env if missing
	@bash scripts/env.sh

db-up: env ## Start Postgres via Docker and wait until healthy
	@bash scripts/db_up.sh

db-down: ## Stop Postgres (data is kept in the pgdata volume)
	@bash scripts/db_down.sh

db-migrate: db-up ## Apply sql/schema.sql (star schema) — safe to re-run any time
	@bash scripts/db_migrate.sh

db-reset: ## DESTRUCTIVE: stop Postgres and delete its data volume (asks to confirm)
	@bash scripts/db_reset.sh

download: env ## Download the TAXI_MONTHS parquet files into data/raw/
	@bash scripts/download.sh

etl: install db-migrate ## Run the Prefect ETL flow (extract -> clean -> transform -> load)
	@.venv/bin/python -m etl.flow

dashboard: install ## Launch the Task 5 Streamlit dashboard (http://localhost:8501)
	@.venv/bin/streamlit run dashboard/app.py

status: ## Show venv / docker / data status
	@bash scripts/status.sh

psql: ## Open a psql shell into the running Postgres container
	@set -a; [ -f .env ] && source .env; set +a; \
	docker exec -it taxi_postgres psql -U "$${POSTGRES_USER:-taxi_admin}" -d "$${POSTGRES_DB:-taxi_dw}"

logs: ## Tail the most recent make-script log file
	@f=$$(ls -t logs/*.log 2>/dev/null | head -1); \
	if [ -z "$$f" ]; then echo "no logs yet"; else echo "tailing $$f"; tail -f "$$f"; fi

audit-log: ## Tail the most recent structured (JSON) ETL run log — Task 4
	@f=$$(ls -t logs/etl_*.jsonl 2>/dev/null | head -1); \
	if [ -z "$$f" ]; then echo "no ETL runs logged yet — run 'make etl' first"; else echo "tailing $$f"; tail -f "$$f"; fi

clean: ## Remove .venv/ and downloaded parquet files (asks to confirm)
	@read -p "This removes .venv/ and data/raw/*.parquet — continue? [y/N] " ans; \
	if [ "$$ans" = "y" ] || [ "$$ans" = "Y" ]; then \
		rm -rf .venv data/raw/*.parquet; \
		echo "[make] cleaned"; \
	else \
		echo "[make] aborted"; \
	fi

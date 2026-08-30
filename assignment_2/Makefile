SHELL := /bin/bash
.DEFAULT_GOAL := help

.PHONY: help setup venv install env infra-up infra-down db-migrate status psql producer consumer dashboard-metrics logs clean

help: ## Show this help
	@echo "Assignment 2 — targets:"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  make %-10s %s\n", $$1, $$2}'

setup: venv install env infra-up db-migrate ## Full setup: venv + deps + Kafka/Postgres + schema (does NOT start the producer/consumer — see 'make producer' / 'make consumer')
	@echo "[make] infra ready — run 'make producer' and 'make consumer' in two separate terminals"

venv: ## Create the Python virtual environment only
	@bash scripts/venv.sh

install: venv ## Install requirements.txt into the venv
	@bash scripts/install.sh

env: ## Copy .env.example -> .env if missing
	@bash scripts/env.sh

infra-up: env ## Start Kafka (KRaft), create the topic, start Postgres + Kafka UI
	@bash scripts/infra_up.sh

infra-down: ## Stop all containers (data volumes are kept)
	@bash scripts/infra_down.sh

db-migrate: ## Apply sql/schema.sql (raw events + aggregation tables)
	@bash scripts/db_migrate.sh

status: ## Show venv / container / topic / table status
	@bash scripts/status.sh

psql: ## Open a psql shell into the streaming Postgres container
	@set -a; [ -f .env ] && source .env; set +a; \
	docker exec -it taxi_stream_postgres psql -U "$${POSTGRES_USER:-taxi_admin}" -d "$${POSTGRES_DB:-taxi_stream}"

producer: install ## Run the Task 2 stream producer (reads parquet -> Kafka)
	@.venv/bin/python -m producer.producer

consumer: install ## Run the Task 3 streaming consumer (Kafka -> Postgres, sliding-window aggregation)
	@.venv/bin/python -m consumer.consumer

logs: ## Tail the most recent make-script log file
	@f=$$(ls -t logs/*.log 2>/dev/null | head -1); \
	if [ -z "$$f" ]; then echo "no logs yet"; else echo "tailing $$f"; tail -f "$$f"; fi

clean: ## Remove .venv/ (asks to confirm) — containers/volumes are untouched, use 'docker compose down -v' for that
	@read -p "This removes .venv/ — continue? [y/N] " ans; \
	if [ "$$ans" = "y" ] || [ "$$ans" = "Y" ]; then \
		rm -rf .venv; \
		echo "[make] cleaned"; \
	else \
		echo "[make] aborted"; \
	fi

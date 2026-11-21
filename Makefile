# Public Banking Complaints Data Platform - developer commands.
# Run `make help` to list them. Requires Docker (with Compose v2) and GNU make.

COMPOSE ?= docker compose
PIPELINE := $(COMPOSE) exec -T pipeline

# Optional: path (inside the container, i.e. relative to the repo root) to a local
# copy of complaints.csv.zip, e.g. `make sample ZIP=data/complaints.csv.zip`
ZIP ?=
# Optional first day for `make collect`, e.g. `make collect SINCE=2025-11-01`
SINCE ?=

.DEFAULT_GOAL := help
.PHONY: help env-check up down reset logs test test-unit sample shell ps \
        ingest collect process process-sample pipeline

help: ## Show this help
	@echo "Available commands:"
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  make %-8s %s\n", $$1, $$2}'

env-check:
	@test -f .env || (echo "ERROR: .env not found. Run: cp config/.env.example .env  (then edit the values)"; exit 1)

up: env-check ## Build images and start all services in the background
	$(COMPOSE) up -d --build
	$(COMPOSE) ps

down: ## Stop and remove containers (data volumes are kept)
	$(COMPOSE) down

reset: ## Stop everything AND delete the MinIO/MongoDB volumes (all stored data is lost)
	@echo "WARNING: removing containers and the minio-data / mongo-data volumes."
	$(COMPOSE) down -v --remove-orphans

logs: ## Follow the logs of all services (Ctrl+C to stop)
	$(COMPOSE) logs -f --tail=100

ps: ## Show service status and health
	$(COMPOSE) ps

test: ## Run the test suite inside the pipeline container
	$(PIPELINE) pytest -v tests

test-unit: ## Run only the fast unit tests (no MinIO/MongoDB needed)
	$(PIPELINE) pytest -v tests --ignore=tests/test_smoke.py

sample: ## Rebuild tests/sample/sample.csv (5,000 Debt collection rows) from the CFPB ZIP
	$(PIPELINE) python ingestion/make_sample.py $(ZIP)

ingest: ## Historical load: full ZIP -> MinIO raw/historical/ (ZIP=data/complaints.csv.zip or download)
	$(PIPELINE) python -m ingestion.historical_load $(ZIP)

collect: ## Incremental API collection -> raw/api/ (from the high-water mark, or SINCE=YYYY-MM-DD)
	$(PIPELINE) python -m ingestion.api_collector $(if $(SINCE),--since $(SINCE))

process: ## Spark job: raw -> curated + quarantine + quality report (MinIO)
	$(PIPELINE) python -m processing.spark_job

process-sample: ## Spark job on tests/sample/sample.csv -> MinIO curated (dev run)
	$(PIPELINE) python -m processing.spark_job --sample --no-api

pipeline: ## Run the whole daily batch once now: collect -> process -> load
	$(PIPELINE) python -m ingestion.scheduler --once

shell: ## Open a bash shell in the pipeline container
	$(COMPOSE) exec pipeline bash

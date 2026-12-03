# Public Banking Complaints Data Platform - developer commands.
# Run `make help` to list them. Requires Docker (with Compose v2) and GNU make.

COMPOSE ?= docker compose
PIPELINE := $(COMPOSE) exec -T pipeline

# Optional: path (inside the container, i.e. relative to the repo root) to a local
# copy of complaints.csv.zip, e.g. `make sample ZIP=data/complaints.csv.zip`
ZIP ?=
# Optional first day for `make collect`, e.g. `make collect SINCE=2025-11-01`
SINCE ?=
# Optional: `make pipeline FORCE=1` runs process/load/aggregate even if nothing new arrived
FORCE ?=

.DEFAULT_GOAL := help
.PHONY: help env-check up down reset logs test test-unit test-dashboard sample shell ps \
        ingest snapshot collect process process-sample pipeline notebook

help: ## Show this help
	@echo "Available commands:"
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  make %-15s %s\n", $$1, $$2}'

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

test-dashboard: ## Dashboard tests (Explorer logic + every page, Streamlit AppTest) in the dashboard container
	$(COMPOSE) exec -T dashboard pytest -v tests/test_dashboard_logic.py tests/test_dashboard_pages.py

test-unit: ## All tests except test_smoke.py (several still need MongoDB/MinIO/Spark: stack up)
	$(PIPELINE) pytest -v tests --ignore=tests/test_smoke.py

sample: ## Rebuild tests/sample/sample.csv (5,000 Debt collection rows) from the CFPB ZIP
	$(PIPELINE) python ingestion/make_sample.py $(ZIP)

ingest: ## Historical load: full ZIP -> MinIO raw/historical/ (ZIP=data/complaints.csv.zip or download)
	$(PIPELINE) python -m ingestion.historical_load $(ZIP)

snapshot: ## Daily bulk snapshot -> raw/historical/ (URL with HEAD check, else local inbox data/complaints.csv.zip)
	$(PIPELINE) python -m ingestion.historical_load

collect: ## Incremental API collection -> raw/api/ (from the high-water mark, or SINCE=YYYY-MM-DD)
	$(PIPELINE) python -m ingestion.api_collector $(if $(SINCE),--since $(SINCE))

process: ## Spark job: raw -> curated + quarantine + quality report (MinIO)
	$(PIPELINE) python -m processing.spark_job

process-sample: ## Spark job on tests/sample/sample.csv -> local data/local_run/ (real curated layer untouched)
	$(PIPELINE) python -m processing.spark_job --sample --no-api --output-base data/local_run

pipeline: ## Run the daily batch once now: collect (snapshot if blocked) -> process -> load -> aggregate (FORCE=1)
	$(PIPELINE) python -m ingestion.scheduler --once $(if $(FORCE),--force)

notebook: ## Run the analysis notebook top to bottom and save its outputs (analytics/analysis.ipynb)
	$(PIPELINE) jupyter execute analytics/analysis.ipynb --inplace --timeout=1800

shell: ## Open a bash shell in the pipeline container
	$(COMPOSE) exec pipeline bash

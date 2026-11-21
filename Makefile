# Public Banking Complaints Data Platform - developer commands.
# Run `make help` to list them. Requires Docker (with Compose v2) and GNU make.

COMPOSE ?= docker compose
PIPELINE := $(COMPOSE) exec -T pipeline

# Optional: path (inside the container, i.e. relative to the repo root) to a local
# copy of complaints.csv.zip for `make sample`, e.g. `make sample ZIP=data/complaints.csv.zip`
ZIP ?=

.DEFAULT_GOAL := help
.PHONY: help env-check up down reset logs test sample shell ps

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

sample: ## Rebuild tests/sample/sample.csv (5,000 Debt collection rows) from the CFPB ZIP
	$(PIPELINE) python ingestion/make_sample.py $(ZIP)

shell: ## Open a bash shell in the pipeline container
	$(COMPOSE) exec pipeline bash

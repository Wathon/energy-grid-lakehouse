# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  Energy Grid Lakehouse — one-command workflows                            ║
# ║  Run `make help` to see everything.                                       ║
# ╚══════════════════════════════════════════════════════════════════════════╝
.DEFAULT_GOAL := help
SHELL := /bin/bash

ROOT        := $(shell pwd)
DAGSTER_DIR := $(ROOT)/dagster_project
DBT_DIR     := $(ROOT)/dbt_project
COMPOSE     := docker compose -f docker/docker-compose.yml

# Ingest window for `make ingest` (override: make ingest FROM=2026-05-01 TO=2026-05-07)
FROM ?= 2026-05-01
TO   ?= 2026-05-07

# Run dbt from the Dagster venv (which owns dbt-duckdb), pointed at the dbt project.
DBT := uv run --directory $(DAGSTER_DIR) dbt
DG  := uv run --directory $(DAGSTER_DIR) dg

.PHONY: help setup minio-up minio-down minio-logs ingest transform build dbt-docs dev \
        evidence-install evidence pipeline check clean nuke

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
	 awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

setup: ## Copy .env.example -> .env (first-time setup)
	@test -f .env || cp .env.example .env
	@echo "✅ .env ready. Defaults target the bundled MinIO; edit if needed."

minio-up: ## Start MinIO (S3) + provision bucket/prefixes
	$(COMPOSE) up -d
	@echo "✅ MinIO console: http://localhost:9001  (minioadmin / minioadmin)"

minio-down: ## Stop MinIO (keep data volume)
	$(COMPOSE) down

minio-logs: ## Tail MinIO logs
	$(COMPOSE) logs -f minio

ingest: ## Bronze: fetch a date range from the ESO API -> MinIO (FROM/TO=YYYY-MM-DD)
	@d="$(FROM)"; \
	while [[ "$$d" < "$(TO)" || "$$d" == "$(TO)" ]]; do \
	  echo "→ ingesting $$d"; \
	  log="/tmp/ingest_$$d.log"; \
	  if $(DG) launch --assets "group:bronze" --partition "$$d" >"$$log" 2>&1; then \
	    echo "  ✅ $$d"; \
	  else \
	    echo "  ❌ $$d — real error below (full log: $$log):"; \
	    grep -iE "error|exception|failed|locked|timeout|connection" "$$log" | tail -n 8 | sed 's/^/      /'; \
	  fi; \
	  d=$$(date -u -d "$$d + 1 day" +%F); \
	done

transform: ## Silver + Gold: run the dbt models through Dagster
	$(DG) launch --job dbt_transform

build: ## Run the dbt project directly (standalone dbt build)
	$(DBT) build --project-dir $(DBT_DIR) --profiles-dir $(DBT_DIR)

dbt-docs: ## Generate + serve dbt documentation (model docs, tests, lineage) at :8080
	$(DBT) docs generate --project-dir $(DBT_DIR) --profiles-dir $(DBT_DIR)
	$(DBT) docs serve --project-dir $(DBT_DIR) --profiles-dir $(DBT_DIR) --port 8080

pipeline: minio-up ingest transform ## Full run: MinIO + Bronze + Silver/Gold

dev: ## Launch the Dagster UI (http://localhost:3000)
	$(DG) dev

check: ## Validate all Dagster definitions load
	$(DG) check defs

evidence-install: ## Install Evidence dependencies
	cd evidence_project && npm install

evidence: ## Build Evidence sources + run the dashboard (http://localhost:3000)
	cd evidence_project && npm run sources && npm run dev

clean: ## Remove local dbt/duckdb/build artifacts
	rm -rf $(DBT_DIR)/target $(DBT_DIR)/dbt_packages $(DBT_DIR)/logs data/*.duckdb
	rm -rf evidence_project/.evidence evidence_project/build

nuke: minio-down ## Stop MinIO and DELETE its data volume
	$(COMPOSE) down -v

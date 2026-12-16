# drop-radar-pipeline — one-liners for everything in the README.
# Windows note: use `python -m venv .venv` then `.venv\Scripts\python` instead of .venv/bin/python,
# or run everything with `docker compose run --rm pipeline ...`.

PY      ?= .venv/bin/python
PIP     ?= .venv/bin/pip
DBT     ?= .venv/bin/dbt
AS_OF   ?= 2026-12-16T09:00:00+09:00

.DEFAULT_GOAL := help

.PHONY: help venv install run run-live gate fault reset-breaker dbt-run dbt-test test clean docker-build docker-run airflow-up airflow-down tree

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

venv: ## Create the local virtualenv
	python3 -m venv .venv

install: venv ## Install runtime + dev dependencies
	$(PIP) install -q --upgrade pip
	$(PIP) install -r requirements-dev.txt

run: ## Full pipeline on demo data (Bronze -> gate -> DuckDB -> dbt run/test -> digest)
	$(PY) run_pipeline.py --as-of $(AS_OF)

run-live: ## One real snapshot from the public Shopify feed
	$(PY) run_pipeline.py --mode live

gate: ## Run only the quality gate / circuit breaker
	$(PY) run_pipeline.py --stage gate --as-of $(AS_OF)

fault: ## Trip the breaker on purpose (fault=row_drop|zero_price|null_sku|price_spike)
	$(PY) run_pipeline.py --as-of $(AS_OF) --fault $(or $(fault),zero_price)

reset-breaker: ## Close an open circuit breaker
	$(PY) run_pipeline.py --stage gate --as-of $(AS_OF) --reset-breaker

dbt-run: ## dbt seed + run only (expects bronze already loaded)
	cd dbt_project && ../$(DBT) seed --profiles-dir . && ../$(DBT) run --profiles-dir .

dbt-test: ## dbt test only
	cd dbt_project && ../$(DBT) test --profiles-dir .

test: ## Unit tests (no warehouse needed) + pipeline smoke test
	$(PY) -m pytest tests -q

clean: ## Remove the local data lake and warehouse (source code untouched)
	rm -rf data dbt_project/target dbt_project/logs
	find . -name '__pycache__' -type d -prune -exec rm -rf {} +

docker-build: ## Build the Airflow/pipeline image
	docker compose build

docker-run: ## Run the whole pipeline inside Docker (no local Python needed)
	docker compose run --rm pipeline

airflow-up: ## Start Airflow standalone on http://localhost:8080 (admin/admin)
	docker compose up -d airflow

airflow-down: ## Stop Airflow
	docker compose down

tree: ## Show the project tree
	find . -type f -not -path './.git/*' -not -path './data/*' -not -path './.venv/*' -not -path '*/target/*' | sort

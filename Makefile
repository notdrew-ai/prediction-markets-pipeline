# Short names for the common jobs. Run `make` to list them.
ENV_FILE := $(wildcard .env)
RUN := uv run $(if $(ENV_FILE),--env-file .env,)
DBT := $(RUN) dbt --project-dir transform --profiles-dir transform
# dbt parse never connects, so it can run on placeholder credentials.
PARSE_ENV := DATABRICKS_HOST=parse-only.invalid DATABRICKS_HTTP_PATH=/sql/parse-only DATABRICKS_TOKEN=parse-only

.DEFAULT_GOAL := help
.PHONY: help setup lint fmt test sample ingest dbt-parse dbt-build ci

help: ## List commands
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-11s %s\n", $$1, $$2}'

setup: ## Install pinned dependencies and the git hooks
	uv sync --frozen
	uv run pre-commit install

lint: ## Lint Python (ruff) and SQL (sqlfluff)
	uv run ruff check .
	uv run ruff format --check .
	uv run sqlfluff lint transform/models

fmt: ## Auto-fix formatting
	uv run ruff check --fix .
	uv run ruff format .
	uv run sqlfluff fix transform/models

test: ## Unit tests (no network needed)
	uv run pytest

sample: ## Live API: land 2 pages of open markets in data/raw
	$(RUN) pm-pipeline ingest polymarket-markets --max-pages 2

ingest: ## Live API: land all open markets in data/raw
	$(RUN) pm-pipeline ingest polymarket-markets

dbt-parse: ## Check the dbt project compiles (no warehouse needed)
	$(PARSE_ENV) uv run dbt parse --project-dir transform --profiles-dir transform

dbt-build: ## Build + test models in your dev schema (needs Databricks in .env)
	$(DBT) build

ci: lint test dbt-parse ## Everything CI runs

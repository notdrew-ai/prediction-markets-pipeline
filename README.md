# Prediction Markets Pipeline

**Are prediction markets well calibrated?** When markets price an outcome at 70%, does it happen about 70% of the time? This repo is the data platform that answers it: a daily ELT pipeline that lands public Polymarket market data, models it with dbt on Databricks, and tests it before anyone looks at a chart.

> **Status: week 1, scaffold.** Ingestion code and tests are in. Loading, models and results arrive in the next milestones. Every number in this README will be measured from this repo's own runs, never estimated.

## Architecture

```mermaid
flowchart LR
    API["Polymarket Gamma API<br/>(public, read-only)"] -->|"Python ingester<br/>retries + backoff"| RAW[("Raw JSONL.gz<br/>one file per run")]
    RAW -->|load| BRONZE[("Databricks<br/>raw schema")]
    BRONZE --> STG["dbt staging<br/>typed, deduped"]
    STG --> INT["dbt intermediate"]
    INT --> MARTS["dbt marts<br/>star schema"]
    MARTS --> BI["Power BI + paginated report<br/>(Project 2)"]
    MARTS --> DOCS["Generated docs<br/>(Project 3)"]
    GHA["GitHub Actions<br/>daily cron + CI"] -.->|orchestrates| API
```

## Stack

Python 3.12 · httpx · dbt Core · Databricks Free Edition (Unity Catalog, Delta) · GitHub Actions · uv · ruff · sqlfluff · pytest · pre-commit · gitleaks

## Run it

Needs [uv](https://docs.astral.sh/uv/) and `make`.

```bash
git clone <this repo> && cd prediction-markets-pipeline
make setup    # pinned dependencies + git hooks
make test     # unit tests, no network
make sample   # live API: lands 2 pages of open markets in data/raw/
make ci       # everything CI runs: lint, tests, dbt parse
```

## How it works

| Stage | What happens | Why |
|---|---|---|
| Ingest | Open markets with ≥ $1,000 lifetime volume ([ADR 0003](docs/decisions/0003-daily-ingest-scope.md)). Paginates the Gamma API (keyset cursors), paced requests, retries 429/5xx with jittered exponential backoff | A daily job has to survive rate limits and blips on its own |
| Land | Writes each run to its own gzipped JSONL file with lineage fields (`_run_id`, `_ingested_at`) and the API payload, minus account/wallet identifier fields | Reruns never overwrite history; a bad transform never forces a re-download |
| Profile | Prints each field's coverage, type and format (dates masked as `9999-99-99…`) after every run | Schema drift shows up in the logs the day it happens |
| Load | _Next milestone:_ raw files into Databricks | |
| Model | dbt staging → intermediate → marts (star schema) | Tested, versioned SQL |
| Check | dbt tests + source freshness, failed runs open a GitHub issue | Bad data is caught before it reaches a chart |

## Data model and lineage

_Pending: published dbt docs site (lineage graph) once the marts exist._

## Tests and data quality

- **Unit tests:** retry/backoff policy, keyset pagination, landing (layout, reruns, no partial files on failure). No network.
- **dbt tests:** grain (`unique` + `not_null` on `market_snapshot_id`), required fields, accepted values, source freshness.
- **CI on every PR:** ruff, sqlfluff, YAML checks, full-history secret scan, pytest, `dbt parse`.

## Results

_Pending first runs._

## Tradeoffs and what I'd do next

- Raw payloads are kept as JSON strings, so an upstream field change can't break loading. Cost: parsing happens in SQL.
- Databricks Free Edition: real lakehouse tooling at $0, but no SLA and a fair-use compute quota. See [ADR 0002](docs/decisions/0002-warehouse.md).

## Data source and terms

- Source: Polymarket's public, read-only APIs, used for personal, non-commercial analysis. Only aggregates and small samples are published; raw pulls are never committed; no wallet-level or trader-level data is stored. See [ADR 0001](docs/decisions/0001-data-source.md).
- Not affiliated with or endorsed by Polymarket. Nothing here is trading advice.

## How I built this

_Written as the project ships: AI-assisted pair programming, and what I verified myself._

## License

Code: [MIT](LICENSE). The market data belongs to its source and is not covered by this license.

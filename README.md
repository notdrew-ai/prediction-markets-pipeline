# Prediction Markets Pipeline

**Are prediction markets well calibrated?** When markets price an outcome at 70%, does it happen about 70% of the time? This repo is the data platform that answers it: a daily ELT pipeline that lands public Polymarket market data, models it with dbt on Databricks, and tests it before anyone looks at a chart.

> **Status: week 1.** The pipeline runs end to end (API → Databricks → dbt tests) on a daily schedule. Models and results arrive in the next milestones. Every number in this README will be measured from this repo's own runs, never estimated.

## Architecture

```mermaid
flowchart LR
    API["Polymarket Gamma API<br/>(public, read-only)"] -->|"Python ingester<br/>retries + backoff"| RAW[("Raw JSONL.gz<br/>one file per run")]
    RAW -->|"PUT + COPY INTO"| BRONZE[("Databricks<br/>raw table")]
    BRONZE -.->|"ids of markets that<br/>left the open set"| REFETCH["Refetch by id<br/>(captures resolutions)"]
    REFETCH --> RAW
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
| Load | `PUT` each file into a Unity Catalog volume, then `COPY INTO` the raw table. The payload stays a JSON string | `COPY INTO` skips files it already loaded, so reruns never duplicate rows; API field changes can't break loading |
| Refetch | Markets that dropped out of the open snapshot are fetched by id (100 per request) each day until their result is final ([ADR 0004](docs/decisions/0004-resolution-capture.md)) | Captures how each market resolved, which the calibration analysis needs. A missed day catches up the next |
| Backfill | A one-time pull of markets that closed in the year before the pipeline started, through a separate manual workflow ([ADR 0005](docs/decisions/0005-closed-market-backfill.md)) | Calibration needs many resolved markets; the daily pipeline only sees the ones that close from now on |
| Price history | Once a market resolves, the whole price history of its first outcome is fetched from the CLOB, 20 markets per request ([ADR 0006](docs/decisions/0006-price-history.md)) | Gives every resolved market a forecast at fixed times before its close, backfilled or not |
| Model | dbt staging → intermediate → marts (star schema) | Tested, versioned SQL |
| Check | dbt tests + source freshness, failed runs open a GitHub issue | Bad data is caught before it reaches a chart |

## Data model and lineage

_Pending: published dbt docs site (lineage graph) once the marts exist._

## Tests and data quality

- **Unit tests:** retry/backoff policy, keyset pagination, landing (layout, reruns, no partial files on failure), loader statements, lookups by id, which markets get refetched and when a result counts as final. No network.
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

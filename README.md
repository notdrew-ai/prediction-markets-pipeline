# Prediction Markets Pipeline

**Are prediction markets well calibrated?** When markets price an outcome at 70%, does it happen about 70% of the time? This repo is the data platform that answers it: a daily ELT pipeline that lands public Polymarket market data, models it with dbt on Databricks, and tests it before anyone looks at a chart.

> **Status: week 2.** The pipeline runs daily end to end (API → Databricks → dbt tests), with a year of resolved markets backfilled and the first calibration results below. Every number in this README is measured from this repo's own runs, never estimated.

## Architecture

```mermaid
flowchart LR
    GAMMA["Polymarket Gamma API<br/>(markets, public)"] -->|"Python ingester<br/>paced, retries + backoff"| RAW[("Raw JSONL.gz<br/>one file per run")]
    CLOB["Polymarket CLOB API<br/>(price history, public)"] -->|"batch requests,<br/>4 at a time"| RAW
    RAW -->|"PUT + COPY INTO"| BRONZE[("Databricks<br/>raw tables")]
    BRONZE -.->|"ids of markets that<br/>left the open set"| REFETCH["Refetch by id<br/>(captures resolutions)"]
    REFETCH --> RAW
    BRONZE --> STG["dbt staging<br/>typed, deduped"]
    STG --> INT["dbt intermediate"]
    INT --> MARTS["dbt marts (star schema)<br/>dim_markets, fct_market_days,<br/>fct_forecasts"]
    MARTS -.->|"resolved markets<br/>without history"| CLOB
    MARTS --> RESULTS["Calibration and Brier score<br/>(saved analyses)"]
    MARTS --> BI["Power BI + paginated report<br/>(Project 2)"]
    MARTS --> DOCS["Generated docs<br/>(Project 3)"]
    GHA["GitHub Actions<br/>daily job, backfill, CI"] -.->|orchestrates| GAMMA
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

Star schema: `dim_markets` (one row per market) with two facts, `fct_market_days` (one row per market per daily snapshot) and `fct_forecasts` (one row per resolved market per horizon). Every model and mart column is documented, and the descriptions are also written into Unity Catalog. The `dbt docs` workflow builds the docs site (descriptions, tests, lineage graph) as one HTML file; it goes on GitHub Pages when the repo is public.

## Tests and data quality

- **Unit tests:** retry/backoff policy, keyset pagination, landing (layout, reruns, no partial files on failure), loader statements, lookups by id, which markets get refetched and when a result counts as final. No network.
- **dbt tests:** every model's grain (`unique` + `not_null` on its key), required fields, accepted values, relationships (every fact row has its market), source freshness, at-least-99.9%-filled tests for fields the API sometimes leaves out, and singular tests (every close time parses; every forecast sits inside its horizon).
- **CI on every PR:** ruff, sqlfluff, YAML checks, full-history secret scan, pytest, `dbt parse`.

## Results

_Measured on 2026-12-09 from all the data loaded so far. Every table comes from a saved analysis (name in brackets), and the Explore workflow reruns it. Method and limits: [ADR 0007](docs/decisions/0007-scoring-forecasts.md)._

**The data.** 1,163,328 markets resolved with a clear winner. That's every closed market with a scheduled end since 2025-12-01 and at least $1,000 traded, plus what the daily job has captured since. Of those, 679,347 have their price history so far; the rest are fetched a little each day. That gives 506,669 forecasts taken 24 hours before the close and 217,484 taken 7 days before. A market only gets a 7-day forecast if it was trading by then. [`forecast_coverage`]

**A day before the close, prices are well calibrated.** In every 10-point bucket, the share of first outcomes that won is within 2.3 points of the average price. [`calibration_buckets`]

| Priced | Forecasts | Average price | Won |
|---|---:|---:|---:|
| 0–10% | 160,730 | 2.7% | 3.2% |
| 10–20% | 47,980 | 14.5% | 16.4% |
| 20–30% | 51,899 | 25.0% | 26.1% |
| 30–40% | 47,278 | 34.7% | 35.4% |
| 40–50% | 55,480 | 45.3% | 43.3% |
| 50–60% | 73,021 | 52.4% | 53.0% |
| 60–70% | 23,402 | 64.5% | 64.0% |
| 70–80% | 18,152 | 74.5% | 72.2% |
| 80–90% | 11,376 | 84.4% | 82.5% |
| 90–100% | 17,351 | 96.0% | 95.3% |

**Brier scores.** Lower is better; always saying 50% scores 0.25. The baseline gives every market the same forecast: the share of first outcomes that won. Skill is how much of the baseline's error the market removes. [`calibration_summary`]

| Horizon | Markets | Forecasts | Brier | Baseline | Skill |
|---|---|---:|---:|---:|---:|
| 24 hours | all | 506,669 | 0.149 | 0.216 | 0.312 |
| 24 hours | Yes/No questions | 288,724 | 0.105 | 0.174 | 0.398 |
| 24 hours | other (teams, over/under, …) | 217,945 | 0.207 | 0.246 | 0.160 |
| 7 days | all | 217,484 | 0.176 | 0.217 | 0.190 |
| 7 days | Yes/No questions | 119,425 | 0.141 | 0.186 | 0.242 |
| 7 days | other | 98,059 | 0.218 | 0.241 | 0.095 |

**A week out, one bucket is far off.** First outcomes priced 40–50% won only 30.1% of the time (49,610 forecasts). Every other bucket, at either horizon, is within 6.2 points. These are mostly soccer "will this team win?" markets (slug prefixes such as `ucl`, `uel`, `epl`, `lal`, `mls`). Priced around 47%, they won 18–34% of the time. Their prices had moved before the forecast, so they aren't untouched starting values. Why they sit so high a week out is still an open question. [`week_ahead_40_50`]

**Read these with the limits in mind.** A market closes when its result is known, which can be long before its scheduled end, and that flatters the 24-hour horizon. Each market is scored on its first listed outcome only. Markets that traded less than $1,000 aren't included.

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

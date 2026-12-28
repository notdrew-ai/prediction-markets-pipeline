# Prediction Markets Pipeline

**Are prediction markets well calibrated?** When markets price an outcome at 70%, does it happen about 70% of the time? This repo is the data platform that answers it: a daily ELT pipeline that lands public Polymarket market data, models it with dbt on Databricks, and tests it before anyone looks at a chart.

> **Status: week 2.** The pipeline runs daily end to end (API → Databricks → dbt tests), with a year of resolved markets backfilled and the first calibration results below. Every number in this README is measured from this repo's own runs, never estimated. Built with an AI coding assistant ([how I used it](#how-i-built-this)).

## Architecture

```mermaid
flowchart LR
    GAMMA["Polymarket Gamma API<br/>(markets, public)"] -->|"Python ingester<br/>paced, retries + backoff"| RAW[("Raw JSONL.gz<br/>one file per run")]
    PRICES["Polymarket Data API v2<br/>(price history, public)"] -->|"one token per request,<br/>4 at a time"| RAW
    RAW -->|"PUT + COPY INTO"| BRONZE[("Databricks<br/>raw tables")]
    BRONZE -.->|"ids of markets that<br/>left the open set"| REFETCH["Refetch by id<br/>(captures resolutions)"]
    REFETCH --> RAW
    BRONZE --> STG["dbt staging<br/>typed, deduped"]
    STG --> INT["dbt intermediate"]
    INT --> MARTS["dbt marts (star schema)<br/>dim_markets, fct_market_days,<br/>fct_forecasts"]
    MARTS -.->|"resolved markets<br/>without history"| PRICES
    MARTS --> RESULTS["Calibration and Brier score<br/>(saved analyses)"]
    MARTS --> BI["Power BI report<br/>(separate repo)"]
    GHA["GitHub Actions<br/>daily job, backfill, CI"] -.->|orchestrates| GAMMA
```

## Stack

Python 3.12 · httpx · dbt Core · Databricks Free Edition (Unity Catalog, Delta) · GitHub Actions · uv · ruff · sqlfluff · pytest · pre-commit · gitleaks · GnuPG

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
| Price history | Once a market resolves, the whole price history of its first outcome is fetched in 12-hour points ([ADR 0006](docs/decisions/0006-price-history.md)): from the CLOB until it was retired on 2026-12-11, from the Data API v2 since ([ADR 0009](docs/decisions/0009-price-history-data-api-v2.md)) | Gives every resolved market a forecast at fixed times before its close, backfilled or not |
| Model | dbt staging → intermediate → marts (star schema) | Tested, versioned SQL |
| Check | dbt tests + source freshness. A failed run opens a GitHub issue, and the run that has caught up closes it | Bad data is caught before it reaches a chart |
| Back up | Each run's raw files are encrypted (GnuPG, AES-256) and kept: 7 days once they're loaded, 30 if they aren't, and the next run that can loads them ([ADR 0008](docs/decisions/0008-encrypted-raw-backups.md), [ADR 0010](docs/decisions/0010-when-databricks-sleeps.md)) | An outage can't lose snapshots that can't be fetched again, and the raw data stays private even in a public repo |

## Data model and lineage

Star schema: `dim_markets` (one row per market) with two facts, `fct_market_days` (one row per market per daily snapshot) and `fct_forecasts` (one row per resolved market per horizon). Every model and mart column is documented, and the descriptions are also written into Unity Catalog. **Docs site: [notdrew-ai.github.io/prediction-markets-pipeline](https://notdrew-ai.github.io/prediction-markets-pipeline/)** (descriptions, tests, lineage graph), rebuilt from the production models whenever they change and weekly. The build fails if any connection setting would end up in the page.

## Tests and data quality

- **Unit tests:** retry/backoff policy, keyset pagination, landing (layout, reruns, no partial files on failure), loader statements, lookups by id, which markets get refetched and when a result counts as final, encrypted backups (round trip, wrong passphrase, a changed file, unsafe paths), which saved copies are still waiting, telling a paused warehouse from a broken one, and the daily job's shell scripts. No network.
- **dbt tests:** every model's grain (`unique` + `not_null` on its key), required fields, accepted values, relationships (every fact row has its market), source freshness, at-least-99.9%-filled tests for fields the API sometimes leaves out, and singular tests (every close time parses; every forecast sits inside its horizon).
- **CI on every PR:** ruff, sqlfluff, YAML checks, full-history secret scan, pytest, `dbt parse`.

## Results

_Measured on 2026-12-09 on the production models, after the price-history backfill finished. Every table comes from a saved analysis (name in brackets), and the Explore workflow reruns it. Method and limits: [ADR 0007](docs/decisions/0007-scoring-forecasts.md)._

**The data.** 1,164,044 markets resolved with a clear winner. That's every closed market with a scheduled end since 2025-12-01 and at least $1,000 traded, plus what the daily job has captured since. Of those, 809,071 have a price history; markets open for less than a day are skipped, since they can't have a forecast at either horizon. That gives 596,319 forecasts taken 24 hours before the close and 251,872 taken 7 days before. A market only gets a 7-day forecast if it was trading by then. [`forecast_coverage`]

**A day before the close, prices are well calibrated.** In every 10-point bucket, the share of first outcomes that won is within 2.1 points of the average price. [`calibration_buckets`]

| Priced | Forecasts | Average price | Won |
|---|---:|---:|---:|
| 0–10% | 185,769 | 2.6% | 2.9% |
| 10–20% | 53,367 | 14.6% | 16.1% |
| 20–30% | 58,955 | 25.0% | 26.0% |
| 30–40% | 53,888 | 34.7% | 35.3% |
| 40–50% | 64,255 | 45.3% | 43.4% |
| 50–60% | 96,781 | 52.2% | 52.5% |
| 60–70% | 27,310 | 64.5% | 64.1% |
| 70–80% | 21,294 | 74.5% | 72.5% |
| 80–90% | 13,283 | 84.4% | 83.1% |
| 90–100% | 21,417 | 96.3% | 95.8% |

**Brier scores.** Lower is better; always saying 50% scores 0.25. The baseline gives every market the same forecast: the share of first outcomes that won. Skill is how much of the baseline's error the market removes. [`calibration_summary`]

| Horizon | Markets | Forecasts | Brier | Baseline | Skill |
|---|---|---:|---:|---:|---:|
| 24 hours | all | 596,319 | 0.149 | 0.218 | 0.316 |
| 24 hours | Yes/No questions | 337,113 | 0.103 | 0.176 | 0.416 |
| 24 hours | other (teams, over/under, …) | 259,206 | 0.209 | 0.247 | 0.151 |
| 7 days | all | 251,872 | 0.173 | 0.216 | 0.200 |
| 7 days | Yes/No questions | 145,068 | 0.139 | 0.186 | 0.251 |
| 7 days | other | 106,804 | 0.219 | 0.242 | 0.096 |

**A week out, one bucket is far off.** First outcomes priced 40–50% won only 30.7% of the time. Every other bucket, at either horizon, is within 6.0 points. Most of this bucket is soccer, and what counts there is the question a market asks. Match winners came within 4.7 points, about as close as other sports. Exact scores, spreads, totals, draws, first-half totals and team totals missed by 15 to 37. (Until 2026-12-28 this page blamed soccer's "will this team win?" markets, because it split the bucket by league only.) [[`week_ahead_by_kind`](measurements/runs/52347909481.md), [`calibration_buckets`](measurements/runs/52347956976.md), both run on 2026-12-28]

| Priced 40–50% a week out | Forecasts | Matches | Average price | Won | Missed by (points) |
|---|---:|---:|---:|---:|---:|
| Soccer: match winner | 9,306 | 7,004 | 45.7% | 41.0% | 4.7 |
| Soccer: exact score | 8,870 | 2,728 | 47.0% | 9.7% | 37.3 |
| Soccer: totals (over/under) | 8,466 | 5,484 | 46.9% | 29.4% | 17.5 |
| Soccer: spreads | 7,093 | 3,965 | 47.3% | 23.4% | 23.9 |
| Soccer: halftime result | 3,603 | 2,584 | 47.4% | 43.8% | 3.6 |
| Soccer: first-half totals | 2,453 | 1,811 | 47.5% | 31.6% | 16.0 |
| Soccer: team totals | 2,374 | 1,397 | 48.2% | 32.9% | 15.2 |
| Soccer: both teams to score | 1,857 | 1,857 | 46.5% | 52.1% | −5.7 |
| Soccer: draw | 1,557 | 1,557 | 45.9% | 29.6% | 16.3 |
| Soccer: smaller kinds | 1,976 | 1,208 | 47.3% | 27.3% | 20.0 |
| Other sports | 5,228 | 2,585 | 46.6% | 42.8% | 3.8 |
| Not about a game | 4,379 | | 46.1% | 32.2% | 13.9 |
| **The whole bucket** | **57,162** | | **46.8%** | **30.7%** | **16.0** |

**Are those just empty order books?** Maybe. This price is the middle of the best bid and the best ask, with an empty side counted as 0 or $1 ([ADR 0009](docs/decisions/0009-price-history-data-api-v2.md#what-this-price-is-2026-12-28)). So with nobody bidding and a best ask of 97 cents, a market is "priced" at 48.5%. My daily snapshots can only hint at an answer. They start once a market has traded $1,000, so only 2,300 week-ahead forecasts have a spread, and a book without a bid has none. Among those, the miss grows with the spread: 1.5 points or less up to 10 cents, 2.9 from 10 to 50 cents, and 8.7 over 50 cents (180 forecasts). [[`week_ahead_spreads`](measurements/runs/52347933437.md)] My next project, [prediction-markets-realtime](https://github.com/notdrew-ai/prediction-markets-realtime), records live order books to settle it.

**Read these with the limits in mind.** A market closes when its result is known, which can be long before its scheduled end, and that flatters the 24-hour horizon. Each market is scored on its first listed outcome only. Markets that traded less than $1,000 aren't included.

## Tradeoffs and what I'd do next

- Raw payloads are kept as JSON strings, so an upstream field change can't break loading. Cost: parsing happens in SQL.
- Databricks Free Edition: real lakehouse tooling at $0, but no SLA and a fair-use compute quota. See [ADR 0002](docs/decisions/0002-warehouse.md). It also pauses a workspace nobody has signed in to for about four days. The daily run then saves its data, opens one issue, and a later run loads what was saved ([ADR 0010](docs/decisions/0010-when-databricks-sleeps.md)).
- GitHub turns off scheduled workflows in a public repo after 60 days without activity. A twice-monthly job re-enables them through the API, which restarts the count, instead of making dummy commits.

## Data source and terms

- Source: Polymarket's public, read-only APIs, used for personal, non-commercial analysis. Only aggregates and small samples are published; raw pulls are never committed, and the daily job's backups of them are encrypted; no wallet-level or trader-level data is stored. See [ADR 0001](docs/decisions/0001-data-source.md).
- Not affiliated with or endorsed by Polymarket. Nothing here is trading advice.

## How I built this

I ran this project, with Claude (Anthropic's AI assistant) writing most of the code and docs. Nothing shipped without my approval, and I can walk you through any part of it.

- **Rules I set.** Public data only. Check each source's terms before using it: Kalshi's didn't allow this use, so it's out ([ADR 0001](docs/decisions/0001-data-source.md)). No secrets in Git, backed by a full-history secret scan on [every pull request](https://github.com/notdrew-ai/prediction-markets-pipeline/pulls?q=is%3Apr+is%3Amerged).
- **Checked before it ships.** Every code change goes through a pull request and passes lint, unit tests and a dbt compile check before I merge it. Every daily run checks that the source data is fresh, then runs the dbt data tests. Manual runs against production need my OK.
- **One miss, one fix.** Early on, I merged the Databricks loader without a live run, and its first real run failed ([the fix](https://github.com/notdrew-ai/prediction-markets-pipeline/pull/4)). Since then, every pipeline change has run end to end on real data before I merged it.
- **Decisions in writing.** The main design choices and their tradeoffs are in [docs/decisions](docs/decisions/).

## License

Code: [MIT](LICENSE). The market data belongs to its source and is not covered by this license.

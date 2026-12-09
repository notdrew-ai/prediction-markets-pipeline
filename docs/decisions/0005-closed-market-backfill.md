# ADR 0005: Backfill a year of closed markets once

- **Status:** Accepted (2026-12-08)
- **Decision:** A separate, manually started workflow (`backfill.yml`) pulls closed markets with at least $1,000 lifetime volume whose scheduled end is on or after a given date (first run: 2025-12-01), loads them as `_endpoint = markets_closed`, and builds the models. They join the daily refetch rows as resolutions.

## Context

- The daily pipeline sees a market's resolution only if it closes after 2026-11-30. A first calibration look used about 3,500 resolved markets from one week, mostly short-lived ones (sports, daily crypto).
- The API can't filter closed markets by when they closed. Its date filter is the *scheduled* end (`endDate`), and markets often close earlier (the endDate trap found in the first live runs). So the only clean way to get "closed in the past year" is a superset by scheduled end, narrowed by `closedTime` in the models.

## How it works

1. `pm-pipeline ingest polymarket-markets --closed --end-date-min 2025-12-01 --volume-min 1000`: the same ingester, pagination, retries and identifier scrubbing as the daily job.
2. Profiled, loaded, and built like a daily run. It shares the daily job's concurrency group, so the two never run at once. Unlike the daily job, it keeps no raw-file artifact (changed 12-08): everything it fetches can be fetched again, and one full backfill could fill the 500 MB of artifact storage GitHub Free includes, which the daily job needs for open snapshots that can't be fetched again.
3. `int_polymarket__market_resolutions` takes each market's latest closed-state row from either source. `dim_markets` now covers backfill-only markets too, with `in_daily_snapshot = false` and `snapshot_days = 0`.
4. The daily refetch counts backfilled markets as settled, so it never fetches them again.

## Why this way

- **Same code path as the daily job**, so the backfill inherits its tests, retries, scrubbing and loader.
- **One-time and manual:** history doesn't change, so there is nothing to schedule. Rerunning is safe: staging keeps the latest row per market per day, and `COPY INTO` skips files it already loaded.

## Consequences

- Backfilled markets have no daily snapshots, so their forecasts must come from the CLOB price history (next step), not from `fct_market_days`.
- The superset includes some markets that closed before the window; filter on `closed_at` when the window matters.
- Markets that resolved in the gap between the backfill window and 2026-11-30 are covered as long as their scheduled end is inside the window.

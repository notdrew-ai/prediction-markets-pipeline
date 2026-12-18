# ADR 0009: Price history moves to the Data API v2

- **Status:** Proposed (2026-12-17). Accepted once the comparison run below shows the two series line up.
- **Decision:** Price history for resolved markets comes from the Data API's `GET /v2/prices-history` instead of the CLOB's `POST /batch-prices-history`: one token per request, `interval=max`, `bucket_seconds=43200`, keeping only the 12-hour bucket points. The record written to `raw.polymarket_price_history` keeps the shape from ADR 0006, so loading, dbt and the forecast definition (ADR 0007) don't change.

## Context

- Every daily run since 2026-12-11 failed at "Fetch price history for resolved markets" with `410 Gone` from `https://clob.polymarket.com/batch-prices-history`. The open-market snapshots kept loading (that step runs earlier), but no market that resolved after 12-11 got a forecast.
- An outside user reported the same in issue #32 and pointed to the Data API v2. Polymarket's docs (checked 2026-12-17) describe `GET https://data-api.polymarket.com/v2/prices-history`: public, one `token_id` per request, cursor pages of up to 10,000 points, `{"data": [{"timestamp", "price", "resolution_seconds"}], "pagination": {"has_more", "next_cursor"}}`.
- Each answer can end with exact ticks (`resolution_seconds` 0): the latest observation and, for a resolved market, a settlement point at its final value.

## How it works

- `pm_pipeline.sources.data_api` asks for each token's whole history in 12-hour buckets and follows `next_cursor` (with a 20-page guard).
- Only points whose `resolution_seconds` is 43,200 are kept. Exact ticks are dropped and counted (`exact_points_dropped`), and so is any other bucket width (`other_widths_dropped`, expected 0).
- A token the API doesn't know (`404`) is stored as an empty history, like a token with no trades, so the existing rule decides when to ask again (ADR 0006). Any other error fails the run as before.
- Pace: at most 5 requests a second (`DATA_API_MIN_INTERVAL_S=0.2`), 4 at once. No limit is published for this route; a `429` is retried after its `Retry-After`.
- Each record notes `"api": "data-api/v2/prices-history"`, so CLOB-era and Data-API-era rows stay distinguishable.

## Verification before trusting it

ADR 0007 reads a forecast at a 12-hour point. If the Data API labelled buckets by their end instead of their start, or priced them differently, every new forecast would shift by 12 hours without any test failing. So `pm-pipeline check price-history-v2` samples stored CLOB histories, fetches the same tokens from the Data API, and reports how many points match in time and price at offsets of −12, 0 and +12 hours. The `Check price history (Data API v2)` workflow runs it on this change's pull request. The switch is accepted only if offset 0 matches (results recorded below).

## Consequences

- One request per token instead of 20: about 1,000–3,000 requests a day instead of 50–150. At 5 a second, the daily step's 20-minute budget covers about 6,000 tokens, so the backlog since 12-11 clears in a run or two.
- The settlement point never becomes a forecast, which is the leak ADR 0007's horizons exist to avoid.
- If Polymarket changes the Data API, the schema guard fails the step loudly, as with the CLOB.

## Alternatives considered

- **Keep the CLOB:** gone (410).
- **Keep the settlement and latest points:** the settlement value is the outcome itself; keeping it would let it leak into forecasts near the close.
- **A third-party indexer** (one was suggested in #32): not Polymarket's own API, with its own terms and uptime; the official route exists.

## Results

_To be filled from the comparison run._

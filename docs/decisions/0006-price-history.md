# ADR 0006: Forecasts come from CLOB price history, fetched once per resolved market

- **Status:** Accepted (2026-12-08). The source changed on 2026-12-17: the CLOB's batch route answers 410 Gone, and price history now comes from the Data API v2 ([ADR 0009](0009-price-history-data-api-v2.md)). The rest of this decision stands.
- **Decision:** After a market resolves decisively, the pipeline fetches the whole price history of its first outcome token from the CLOB (`POST /batch-prices-history`, points every 12 hours) and stores it in a second raw table, `raw.polymarket_price_history`. Calibration reads forecasts from this history for every market, backfilled or not.

## Context

- Calibration asks what the market said some time before it closed (a day, a week) and compares that with what happened.
- Markets from the backfill (ADR 0005) have no daily snapshots. Markets the pipeline did snapshot have one price per day, taken whenever the job ran.
- The CLOB keeps each outcome token's price history after the market resolves, so one source can cover every market at the same horizons.

## How it works

1. **Work list:** decisively resolved markets in `dim_markets` with a first-outcome token and no history yet, newest close first. Only markets open for at least 24 hours (or with an unknown opening time) are included, added 12-08: the shortest forecast horizon is 24 hours (ADR 0007), and most resolved markets are shorter (15-minute crypto markets, single games). Capped per run: 100,000 in the daily job, 500,000 in the backfill. The rest waits for the next run.
2. **Fetch:** 20 tokens per request (the documented cap), `interval = max`, `fidelity = 720` minutes. Up to 4 requests run at once (added 12-09), and the client starts at most 10 a second, a tenth of the documented 1,000 per 10 seconds for `/prices-history`. Measured one at a time on 12-09: 25,005 requests in 6,568 s (3.8 a second, right at the old pace of 4 a second), so the pace was the limit, not the API. Finer fidelity returns nothing for resolved markets (reported by API users). The step fails loudly if the answer has an unexpected shape or includes tokens that weren't asked for.
3. **Store:** one raw row per token per fetch, including tokens with no points. The loader now feeds two raw tables from the same volume, each with its own file pattern.
   - An empty answer only counts as final once it was fetched at least 24 hours after the close. Right after a close the CLOB sometimes has nothing yet: of markets that traded for more than 2 days, 14 of 214 fetched within 2 hours of their close came back empty, against 0 of 6,528 fetched later (analysis `price_history_empty`, 12-08). Before the 24 hours are up, the market is asked again on the next run.
   - Markets that opened and closed between two 12-hour points have no points at all. That's expected, and they have no forecast at calibration's horizons anyway.
4. **Long runs:** the work list is fetched in parts of 2,000 markets, each landed as its own file (`run_id=<id>-part0001.jsonl.gz`). A run can have a time budget: once it's spent, no new part starts. The daily job allows 20 minutes. The backfill allows up to 110, shrunk to fit the time its job has left; it can also run in a price-history-only mode (`history_only`) to catch up after a big backfill. The load step runs even if the fetch failed part-way. So a timeout or an API outage costs one part at most, and the next run picks up the rest.
5. **Model:** `stg_polymarket__price_history` has one row per token per point (unique per token and time, prices between 0 and 1).

## Why this way

- **One forecast source** for all markets, at fixed horizons, instead of mixing daily snapshot prices with history.
- **Fetched once:** a resolved market's history doesn't change, so it never needs refreshing.
- **Cheap:** about 20 markets per request; a normal day resolves 1,000–3,000 markets (50–150 requests).

## Consequences

- The forecast horizon is limited by the 12-hour spacing.
- The daily snapshot prices stay useful for liquidity, spreads and a cross-check against the history.
- If the CLOB ever drops history for old markets, those markets get an empty history row and fall out of calibration; the coverage analysis (`price_history_coverage`) shows how many.

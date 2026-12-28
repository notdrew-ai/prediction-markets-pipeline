# ADR 0009: Price history moves to the Data API v2

- **Status:** Accepted (2026-12-17), after the comparison below.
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

ADR 0007 reads a forecast at a 12-hour point. If the Data API put a bucket's closing price on its opening time, every new forecast would quietly use a price from 12 hours later, and no test would fail. So `pm-pipeline check price-history-v2` samples stored CLOB histories at random, fetches the same tokens from the Data API, and compares the two. The `Check price history (Data API v2)` workflow runs it on this change's pull request.

The first plan was to count exact time matches at offsets of −12, 0 and +12 hours. That found almost none: the CLOB stamped each point about 20 seconds after the 12-hour mark, while the Data API stamps the mark itself. So the check now compares each stored point with two Data API points: the one at the mark just before it (the bucket that contains it) and the one 12 hours later (the next bucket). If the Data API's point at a mark held the price from 12 hours later, stored prices would match the next bucket instead.

## Consequences

- One request per token instead of 20: about 1,000–3,000 requests a day instead of 50–150. At 5 a second, the daily step's 20-minute budget covers about 6,000 tokens, so the backlog since 12-11 clears in a run or two.
- The settlement point never becomes a forecast, which is the leak ADR 0007's horizons exist to avoid.
- If Polymarket changes the Data API, the schema guard fails the step loudly, as with the CLOB.
- Point times differ by era: CLOB-era points sit seconds after each 12-hour mark (under a minute for 99.8% of the sample below), Data-API-era points sit on it. Staging keeps only each token's latest fetch, so one token's series never mixes the two. Stored times stay as the API gave them; rounding them to the mark would rewrite measured data and could merge two points that share a bucket.
- A forecast can differ between the eras only for a market that closed within that gap after 00:00 or 12:00 UTC. There, a CLOB-era forecast uses the point 12 hours earlier, because the point just after the mark falls seconds short of the horizon. Both follow ADR 0007's rule.

## Alternatives considered

- **Keep the CLOB:** gone (410).
- **Keep the settlement and latest points:** the settlement value is the outcome itself; keeping it would let it leak into forecasts near the close.
- **A third-party indexer** (one was suggested in #32): not Polymarket's own API, with its own terms and uptime; the official route exists.

## Results

Run [50201794935](https://github.com/notdrew-ai/prediction-markets-pipeline/actions/runs/50201794935), a random sample of 300 resolved-market tokens on 2026-12-18 (UTC):

| Measure | Result |
|---|---|
| Stored CLOB points / Data API points | 6,332 / 6,745 |
| Data API points on a 12-hour mark | 6,745 (100%) |
| Stored points 1–60 s after a mark | 6,320 (99.8%); 10 more within an hour, 2 on the mark |
| Median gap from a stored point to the nearest Data API point | 21 s |
| Same price as the bucket that contains it (within 0.0005) | 6,017 of 6,264 (96.1%) |
| Same price as the next bucket | 2,135 of 5,929 (36.0%) |
| Where the price differs from its bucket (247 points) | median gap 0.005, 95th percentile 0.11, largest 0.43 |
| Stored points with no Data API point at their mark or the next | 53 (0.8%): 19 before the Data API series starts, 34 in gaps inside it |
| Exact ticks dropped / other bucket widths / tokens not found | 301 / 0 / 0 |

Two earlier runs on other random samples ([50200461971](https://github.com/notdrew-ai/prediction-markets-pipeline/actions/runs/50200461971) and [50201014354](https://github.com/notdrew-ai/prediction-markets-pipeline/actions/runs/50201014354)) found at most one exact time match among about 5,000 stored points each. In the second, stored points sat a median 20 s from the nearest Data API point.

What it means:

- The Data API's point at a mark holds the price at that mark. 96% of stored points agree with the point at their mark, against 36% for the point 12 hours later; that 36% is roughly how often a price doesn't move in 12 hours. So new forecasts don't shift by 12 hours, and the switch is accepted.
- Where a stored point differs from its bucket, it's usually by half a cent. This check doesn't show why; a price can move in the seconds between the mark and the CLOB's sample.

## What this price is (2026-12-28)

The API's docs don't say what the points are a price of. [A check against live order books](../../measurements/runs/52346828825.md) shows it: a price is the middle of the best bid and the best ask, with an empty side counted as 0 or $1. It took open soccer markets with someone on at least one side of the book, 339 of them. The history's newest price was exactly that middle for 334, half a cent off for 3, and further off for 2, both with a bid and an ask within 10 cents. For 113 of the 339, nobody was bidding. With nobody on either side (10 books), the history keeps its last price.

- So a price isn't always one that anybody offered. A book with no bid and a best ask of 97 cents is in the history at 48.5 cents, and ADR 0007 scores that as a forecast of 48.5%.
- The CLOB's older history held the same kind of price: 96.1% of its points equal the Data API's (see Results).
- When nobody bids, the markets API [leaves `bestBid` out](../../measurements/runs/52346438123.md). `bid_ask_spread` is empty on those days, so `week_ahead_spreads` doesn't see the emptiest books.

# ADR 0004: Capture resolutions by refetching markets by id

- **Status:** Accepted (2026-11-30)
- **Decision:** After the daily open-market snapshot is loaded, the job fetches by id every market that was in an earlier snapshot (at or above that snapshot's volume cutoff) but is missing from today's, and keeps doing so each day until the market's result is final. These rows land with `_endpoint = markets_by_id`.

## Context

- The accuracy question needs each market's final outcome. Open snapshots never contain it: a market leaves the open set when it closes.
- The API can't list "markets that closed since yesterday". Its date filters are on the start and the *scheduled* end (`endDate`), and filtering closed markets on `endDate` returned markets that had closed 13 months earlier.
- `GET /markets/keyset` accepts an `id` filter, at most 100 ids per request. Its `closed` filter defaults to `false`; `closed=any` returns open and closed markets, but only together with an identifier filter. (Gamma API docs, checked 2026-11-30.)

## How it works

1. **Which markets.** One SQL query over the raw table, run before dbt in the same job. It selects markets seen open in the last 30 days with volume at or above the cutoff of today's open run, that are not in today's run and are not settled yet.
2. **Settled** means closed, and either `umaResolutionStatus = resolved` or every outcome price is exactly 0 or 1. The same rule is in Python (`is_settled`) and in the query.
3. **Fetch.** 100 ids per request with `closed=any`. The job fails if the API returns a market it wasn't asked for, which would mean the filter changed. Ids it doesn't return are counted as missing and tried again the next day.
4. **Guards.** The step refuses to run against an open run that isn't loaded yet or was a sample (`max_pages`). Against a sample, every market outside it would look closed.
5. **Staging grain** becomes market × ingest date × endpoint, so a market's morning snapshot and its same-day refetch both survive deduplication.

## Why this way

- **Heals itself.** A missed day is caught up the next day. A market that closed but isn't resolved yet (a UMA proposal or dispute) is fetched again each day until it settles.
- **Cheap.** Only markets that left the open set are fetched, 100 per request.
- **Anchored to an exact run**, so a partial or sampled run can't make healthy markets look closed.

## Consequences

- A market that hasn't settled 30 days after it was last seen open stops being refetched. The one-time backfill of closed markets (M5) covers those, and markets resolved before the pipeline started.
- The raw table now holds two kinds of rows. Anything downstream filters on `_endpoint`.
- The selection query lives in Python because it must run before dbt builds anything. Its settled rule must stay in step with `is_settled`, and `transform/analyses/refetch_outcomes.sql` applies the same rule.

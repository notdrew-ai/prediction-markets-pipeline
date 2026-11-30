# ADR 0003: Daily ingest scope

- **Status:** Accepted (2026-11-30)
- **Decision:** The daily job snapshots open markets with **at least $1,000 of lifetime trading volume** (`volume_num_min=1000` on the Gamma API). The cutoff lives in the repo variable `VOLUME_MIN` (default 1000).

## Context

The first full pull returned 127,026 open markets in 1,271 requests (5.5 minutes). 70% of them had no volume field at all: they have never traded. Their prices are untraded defaults, so they add rows without adding information.

## Measurement (latest snapshot, 2026-11-30, `transform/analyses/market_volume_distribution.sql`)

| Lifetime volume ≥ | Markets kept | Share of markets | Share of traded volume |
|---|---|---|---|
| $1 | 38,157 | 30.0% | ~100% |
| $100 | 31,473 | 24.8% | ~100% |
| **$1,000** | **18,347** | **14.4%** | **99.9%** |
| $10,000 | 5,834 | 4.6% | 99.0% |
| $100,000 | 1,716 | 1.4% | 96.4% |

## Why $1,000

- Keeps 99.9% of traded volume while dropping 86% of rows.
- Keeps enough markets (18k) for analysis by event and category. $10,000 would keep only 5.8k.
- Lifetime volume only grows, so a market enters the snapshot once it crosses the line and never flickers out.

## Consequences

- About 7x fewer rows per day, and roughly 185 requests instead of 1,271.
- Markets are tracked from the day they cross $1,000, not from launch. Price history before that comes from the CLOB price-history backfill (M5), not from daily snapshots.
- Analyses must say "markets with ≥ $1,000 traded". That's a scope, stated up front, not a hidden filter.

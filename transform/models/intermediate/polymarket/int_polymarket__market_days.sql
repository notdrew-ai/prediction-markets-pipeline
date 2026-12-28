-- Grain: one row per market per day it was in the open snapshot, at the ingest's
-- volume cutoff. 2026-11-30 also holds one unfiltered snapshot of every open
-- market; filtering here keeps every day on the same footing (ADR 0003).

with

open_snapshots as (

    select *
    from {{ ref('stg_polymarket__markets') }}
    where
        _endpoint = 'markets_open'
        and volume_usd >= {{ var('min_volume_usd') }}

)

select
    concat_ws('|', market_id, cast(ingest_date as string)) as market_day_id,
    market_id,
    ingest_date as snapshot_date,
    _ingested_at as snapshot_at,
    question,
    market_slug,
    event_id,
    event_slug,
    is_neg_risk,
    sports_market_type,
    outcomes,
    transform(outcome_prices_raw, price -> try_cast(price as double)) as outcome_prices,
    -- The price of the first listed outcome ("Yes", or the first team named), read
    -- as the market's probability that it wins. Calibration checks it against
    -- what happened.
    try_cast(try_element_at(outcome_prices_raw, 1) as double) as first_outcome_price,
    last_trade_price,
    best_bid,
    best_ask,
    best_ask - best_bid as bid_ask_spread,
    volume_usd,
    volume_24h_usd,
    liquidity_usd,
    starts_at,
    ends_at
from open_snapshots

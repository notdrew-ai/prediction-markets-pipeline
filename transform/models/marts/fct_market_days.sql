-- Grain: one row per market per snapshot day. The day's forecast (the first
-- outcome's price) sits next to what happened, once the market resolved.

with

market_days as (

    select * from {{ ref('int_polymarket__market_days') }}

),

resolutions as (

    select * from {{ ref('int_polymarket__market_resolutions') }}

)

select
    market_days.market_day_id,
    market_days.market_id,
    market_days.snapshot_date,
    market_days.snapshot_at,
    market_days.first_outcome_price,
    market_days.last_trade_price,
    market_days.best_bid,
    market_days.best_ask,
    market_days.bid_ask_spread,
    market_days.volume_usd,
    market_days.volume_24h_usd,
    market_days.liquidity_usd,
    resolutions.resolution_type,
    -- 1 if the first listed outcome won, 0 if another did. Null until decisive.
    case
        when resolutions.resolution_type = 'decisive'
            then cast(resolutions.winning_outcome_position = 1 as int)
    end as first_outcome_won,
    -- How far ahead of the close this snapshot was taken (negative: after it).
    round(
        (unix_timestamp(resolutions.closed_at) - unix_timestamp(market_days.snapshot_at))
        / 3600.0,
        1
    ) as hours_before_close
from market_days
left join resolutions on market_days.market_id = resolutions.market_id

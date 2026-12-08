-- First look at calibration: when the market priced the first outcome at X%, how
-- often did that outcome win? One forecast per market: its last snapshot taken at
-- least 24 hours before it closed. Decisive resolutions only. The sample is small
-- and skewed toward short markets (sports, daily crypto) until the backfill (M5).
-- Run it with the Explore workflow (analysis: calibration_preview).

with

forecasts as (

    select
        market_id,
        first_outcome_price,
        first_outcome_won
    from {{ ref('fct_market_days') }}
    where
        first_outcome_won is not null
        and first_outcome_price is not null
        and hours_before_close >= 24
    qualify row_number() over (partition by market_id order by snapshot_at desc) = 1

),

bucketed as (

    select
        least(floor(first_outcome_price * 10), 9) as price_bucket,
        first_outcome_price,
        first_outcome_won
    from forecasts

)

select
    concat(
        cast(price_bucket * 10 as int), '-', cast(price_bucket * 10 + 10 as int), '%'
    ) as priced_at,
    count(*) as markets,
    round(avg(first_outcome_price), 3) as avg_price,
    round(avg(first_outcome_won), 3) as share_won,
    round(avg(power(first_outcome_price - first_outcome_won, 2)), 4) as brier_score
from bucketed
group by price_bucket
order by price_bucket

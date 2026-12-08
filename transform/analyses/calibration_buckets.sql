-- Calibration: when the market priced the first outcome at X%, how often did it
-- win? One row per horizon and 10-point price bucket. A well-calibrated market
-- has won_minus_price near 0 in every bucket (ADR 0007). Run it with the Explore
-- workflow (analysis: calibration_buckets).

select
    horizon_hours,
    concat(
        cast(price_bucket * 10 as string), '-', cast(price_bucket * 10 + 10 as string), '%'
    ) as priced_at,
    count(*) as forecasts,
    round(avg(first_outcome_price), 3) as avg_price,
    round(avg(first_outcome_won), 3) as share_won,
    round(avg(first_outcome_won) - avg(first_outcome_price), 3) as won_minus_price
from {{ ref('fct_forecasts') }}
group by horizon_hours, price_bucket
order by horizon_hours, price_bucket

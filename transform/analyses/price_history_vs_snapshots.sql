-- Is the price history the same series as our daily snapshots? Each snapshot's
-- first-outcome price is compared with the history point closest in time (at
-- most 6 hours apart). If the history's token were another outcome's, it would
-- sit near 1 minus the snapshot price instead. Run it with the Explore workflow
-- (analysis: price_history_vs_snapshots).

with

candidates as (

    select
        fct_market_days.market_day_id,
        fct_market_days.first_outcome_price as snapshot_price,
        price_points.price as history_price,
        abs(unix_timestamp(price_points.priced_at) - unix_timestamp(fct_market_days.snapshot_at))
            as seconds_apart
    from {{ ref('fct_market_days') }} as fct_market_days
    inner join {{ ref('stg_polymarket__price_history') }} as price_points
        on fct_market_days.market_id = price_points.market_id
    where fct_market_days.first_outcome_price is not null

),

pairs as (

    select
        market_day_id,
        snapshot_price,
        history_price
    from candidates
    where seconds_apart <= 6 * 3600
    qualify row_number() over (partition by market_day_id order by seconds_apart) = 1

)

select
    count(*) as pairs,
    round(percentile_approx(abs(history_price - snapshot_price), 0.5), 4) as median_gap,
    round(percentile_approx(abs(history_price - (1 - snapshot_price)), 0.5), 4)
        as median_gap_flipped,
    round(avg(cast(abs(history_price - snapshot_price) <= 0.05 as int)), 3) as share_within_5c,
    count_if(abs(history_price - (1 - snapshot_price)) < abs(history_price - snapshot_price) - 0.1)
        as closer_flipped
from pairs

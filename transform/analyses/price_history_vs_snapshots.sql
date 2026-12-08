-- Is the price history the same series as our daily snapshots? Each snapshot's
-- first-outcome price is compared with the history point closest in time (at
-- most 6 hours apart). If the history's token were another outcome's, it would
-- sit near 1 minus the snapshot price instead. Run it with the Explore workflow
-- (analysis: price_history_vs_snapshots).

with

candidates as (

    select
        fct_market_days.market_day_id,
        fct_market_days.market_id,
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
        market_id,
        snapshot_price,
        history_price,
        abs(history_price - snapshot_price) as gap,
        abs(history_price - (1 - snapshot_price)) as gap_flipped
    from candidates
    where seconds_apart <= 6 * 3600
    qualify row_number() over (partition by market_day_id order by seconds_apart) = 1

),

-- A pair is "flipped" when the mirror fits clearly better (by more than 10
-- cents). A market can flip once because the price moved fast between the two
-- readings; a swapped token would flip most of a market's pairs.
per_market as (

    select
        market_id,
        count(*) as pairs,
        count_if(gap_flipped < gap - 0.1) as flipped_pairs
    from pairs
    group by market_id

),

summary as (

    select
        count(*) as pairs,
        round(100 * percentile_approx(gap, 0.5), 2) as median_cents_apart,
        round(100 * percentile_approx(gap_flipped, 0.5), 2) as flipped_cents_apart,
        round(avg(cast(gap <= 0.05 as int)), 3) as share_within_5c
    from pairs

)

select
    summary.pairs,
    summary.median_cents_apart,
    summary.flipped_cents_apart,
    summary.share_within_5c,
    sum(per_market.flipped_pairs) as flipped_pairs,
    count_if(per_market.pairs >= 2 and per_market.flipped_pairs > per_market.pairs / 2)
        as flipped_markets
from summary
cross join per_market
group by
    summary.pairs,
    summary.median_cents_apart,
    summary.flipped_cents_apart,
    summary.share_within_5c

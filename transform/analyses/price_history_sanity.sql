-- Does the price history line up with how the markets resolved? The history is
-- the first outcome's; if its token were mixed up with another outcome's, the
-- last price would point at the loser. Also shows when the history ends relative
-- to the close. Run it with the Explore workflow (analysis: price_history_sanity).

with

last_points as (

    select
        market_id,
        max(priced_at) as last_point_at,
        max_by(price, priced_at) as last_price
    from {{ ref('stg_polymarket__price_history') }}
    group by market_id

),

checked as (

    select
        last_points.last_point_at,
        dim_markets.closed_at,
        case
            when dim_markets.winning_outcome = try_element_at(dim_markets.outcomes, 1)
                then last_points.last_price
            else 1 - last_points.last_price
        end as winner_last_price
    from last_points
    inner join {{ ref('dim_markets') }} as dim_markets
        on last_points.market_id = dim_markets.market_id
    where dim_markets.resolution_type = 'decisive'

)

select
    count(*) as markets_checked,
    round(avg(winner_last_price), 3) as winner_last_price,
    round(avg(cast(winner_last_price > 0.5 as int)), 3) as share_agreeing,
    count_if(winner_last_price < 0.5) as disagreeing,
    round(
        percentile_approx((unix_timestamp(last_point_at) - unix_timestamp(closed_at)) / 3600, 0.5),
        1
    ) as hours_end_vs_close
from checked

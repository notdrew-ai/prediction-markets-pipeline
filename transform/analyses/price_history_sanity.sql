-- Does the price history line up with how the markets resolved? The history is
-- the first outcome's; if its token were mixed up with another outcome's, the
-- last price would point at the loser even when the history runs right up to
-- the close. Rows split markets by when their history ends. Run it with the
-- Explore workflow (analysis: price_history_sanity).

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
        (unix_timestamp(dim_markets.closed_at) - unix_timestamp(last_points.last_point_at))
        / 3600 as hours_before_close,
        case
            when dim_markets.winning_outcome = try_element_at(dim_markets.outcomes, 1)
                then last_points.last_price
            else 1 - last_points.last_price
        end as winner_last_price
    from last_points
    inner join {{ ref('dim_markets') }} as dim_markets
        on last_points.market_id = dim_markets.market_id
    where dim_markets.resolution_type = 'decisive'

),

bucketed as (

    select
        hours_before_close,
        winner_last_price,
        case
            when hours_before_close < 0 then '1. after the close'
            when hours_before_close <= 12 then '2. within 12h of it'
            when hours_before_close <= 48 then '3. 12h to 2d before'
            when hours_before_close <= 168 then '4. 2d to 7d before'
            else '5. over 7d before'
        end as history_ends
    from checked

)

select
    history_ends,
    count(*) as markets,
    round(avg(winner_last_price), 3) as winner_last_price,
    round(avg(cast(winner_last_price > 0.5 as int)), 3) as share_agreeing,
    count_if(winner_last_price < 0.5) as disagreeing
from bucketed
group by history_ends
order by history_ends

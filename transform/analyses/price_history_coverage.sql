-- How much CLOB price history we hold: markets fetched, how many came back with
-- points, points per market, and the time span covered. Run it with the Explore
-- workflow (analysis: price_history_coverage).

with

per_market as (

    select
        market_id,
        count(*) as points,
        min(priced_at) as first_point_at,
        max(priced_at) as last_point_at
    from {{ ref('stg_polymarket__price_history') }}
    group by market_id

),

fetched as (

    select count(distinct get_json_object(payload, '$.market_id')) as markets_fetched
    from {{ source('polymarket', 'price_history') }}

)

select
    fetched.markets_fetched,
    count(per_market.market_id) as markets_with_points,
    sum(per_market.points) as points,
    round(avg(per_market.points), 1) as avg_points_per_market,
    min(per_market.first_point_at) as earliest_point,
    max(per_market.last_point_at) as latest_point
from fetched
cross join per_market
group by fetched.markets_fetched

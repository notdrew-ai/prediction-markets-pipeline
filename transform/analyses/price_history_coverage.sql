-- How much CLOB price history we hold: markets fetched, how many came back with
-- points, how far apart the points are, and the time span covered. Run it with
-- the Explore workflow (analysis: price_history_coverage). Six short columns,
-- so the whole row fits in the run summary.

with

points as (

    select
        market_id,
        priced_at,
        (
            unix_timestamp(priced_at)
            - unix_timestamp(lag(priced_at) over (partition by market_id order by priced_at))
        ) / 3600 as hours_since_previous
    from {{ ref('stg_polymarket__price_history') }}

),

fetched as (

    select count(distinct get_json_object(payload, '$.market_id')) as markets_fetched
    from {{ source('polymarket', 'price_history') }}

)

select
    fetched.markets_fetched,
    count(distinct points.market_id) as markets_with_points,
    count(*) as points,
    percentile_approx(points.hours_since_previous, 0.5) as median_gap_hours,
    min(points.priced_at) as earliest_point,
    max(points.priced_at) as latest_point
from points
cross join fetched
group by fetched.markets_fetched

-- How much CLOB price history we hold, and whether it lines up with how the
-- markets resolved. If the first outcome's token were mixed up with another
-- outcome's, the last price would point at the loser. Run it with the Explore
-- workflow (analysis: price_history_coverage).

with

points as (

    select
        market_id,
        priced_at,
        price,
        (
            unix_timestamp(priced_at)
            - unix_timestamp(lag(priced_at) over (partition by market_id order by priced_at))
        ) / 3600 as hours_since_previous
    from {{ ref('stg_polymarket__price_history') }}

),

per_market as (

    select
        market_id,
        count(*) as points,
        min(priced_at) as first_point_at,
        max(priced_at) as last_point_at,
        max_by(price, priced_at) as last_price
    from points
    group by market_id

),

checked as (

    select
        per_market.market_id,
        per_market.points,
        per_market.first_point_at,
        per_market.last_point_at,
        per_market.last_price,
        dim_markets.closed_at,
        dim_markets.winning_outcome = try_element_at(dim_markets.outcomes, 1) as first_outcome_won
    from per_market
    inner join {{ ref('dim_markets') }} as dim_markets
        on per_market.market_id = dim_markets.market_id

),

fetched as (

    select count(distinct get_json_object(payload, '$.market_id')) as markets_fetched
    from {{ source('polymarket', 'price_history') }}

),

gaps as (

    select percentile_approx(points.hours_since_previous, 0.5) as median_hours_between_points
    from points
    where points.hours_since_previous is not null

)

select
    fetched.markets_fetched,
    gaps.median_hours_between_points,
    count(*) as markets_with_points,
    sum(checked.points) as points,
    round(avg(checked.points), 1) as avg_points_per_market,
    min(checked.first_point_at) as earliest_point,
    max(checked.last_point_at) as latest_point,
    round(
        avg(
            case
                when checked.first_outcome_won then checked.last_price
                else 1 - checked.last_price
            end
        ),
        3
    ) as avg_last_price_of_winner,
    round(avg(cast((checked.last_price > 0.5) = checked.first_outcome_won as int)), 3)
        as share_last_price_agrees,
    round(
        avg((unix_timestamp(checked.last_point_at) - unix_timestamp(checked.closed_at)) / 3600), 1
    ) as avg_hours_last_point_after_close
from checked
cross join fetched
cross join gaps
group by fetched.markets_fetched, gaps.median_hours_between_points

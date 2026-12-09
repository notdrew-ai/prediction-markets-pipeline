-- In a one-winner event (neg risk: home / draw / away, or a list of candidates),
-- the Yes prices of its markets at one moment should add up to about 1. If they
-- add up to much more, at least some of them are not real forecasts (for
-- example midpoints of nearly empty order books). Splits week-ahead forecasts
-- in such events by that sum, taken at the forecast's own 12-hour point. Run it
-- with the Explore workflow (analysis: week_ahead_event_sums).

with

forecasts as (

    select
        fct_forecasts.market_id,
        fct_forecasts.priced_at,
        fct_forecasts.first_outcome_price,
        fct_forecasts.first_outcome_won,
        dim_markets.event_id
    from {{ ref('fct_forecasts') }} as fct_forecasts
    inner join {{ ref('dim_markets') }} as dim_markets
        on fct_forecasts.market_id = dim_markets.market_id
    where
        fct_forecasts.horizon_hours = 168
        and dim_markets.is_neg_risk
        and dim_markets.is_yes_no
        and dim_markets.event_id is not null

),

event_markets as (

    select
        market_id,
        event_id
    from {{ ref('dim_markets') }}
    where is_neg_risk and event_id is not null

),

event_sums as (

    select
        forecasts.market_id,
        sum(price_points.price) as price_sum
    from forecasts
    inner join event_markets on forecasts.event_id = event_markets.event_id
    inner join {{ ref('stg_polymarket__price_history') }} as price_points
        on
            event_markets.market_id = price_points.market_id
            and forecasts.priced_at = price_points.priced_at
    group by forecasts.market_id

),

labeled as (

    select
        forecasts.first_outcome_price,
        forecasts.first_outcome_won,
        case
            when event_sums.price_sum < 0.9 then 'a. under 0.9'
            when event_sums.price_sum <= 1.1 then 'b. 0.9 to 1.1'
            when event_sums.price_sum <= 1.5 then 'c. 1.1 to 1.5'
            else 'd. over 1.5'
        end as event_price_sum
    from forecasts
    inner join event_sums on forecasts.market_id = event_sums.market_id

)

select
    event_price_sum,
    count(*) as forecasts,
    round(avg(first_outcome_price), 3) as avg_price,
    round(avg(first_outcome_won), 3) as share_won,
    round(avg(power(first_outcome_price - first_outcome_won, 2)), 4) as brier_score
from labeled
group by event_price_sum
order by event_price_sum

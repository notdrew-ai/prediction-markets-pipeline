-- Are week-ahead prices less reliable when the order book is thin? The price history
-- has prices only, but our own daily snapshots also have the bid-ask spread. For
-- week-ahead forecasts with a snapshot within 12 hours of the price point, this
-- splits them by that spread and shows how far the share that won is from the
-- average price. If wide spreads are where week-ahead prices miss (see
-- week_ahead_by_kind), the prices there are mostly empty books, not forecasts. The
-- emptiest ones aren't in here: when nobody bids there's no spread (ADR 0009).
-- Run it with the Explore workflow (analysis: week_ahead_spreads).

with

paired as (

    select
        fct_forecasts.forecast_id,
        fct_forecasts.first_outcome_price,
        fct_forecasts.first_outcome_won,
        fct_market_days.bid_ask_spread,
        abs(unix_timestamp(fct_market_days.snapshot_at) - unix_timestamp(fct_forecasts.priced_at))
            as seconds_apart
    from {{ ref('fct_forecasts') }} as fct_forecasts
    inner join {{ ref('fct_market_days') }} as fct_market_days
        on fct_forecasts.market_id = fct_market_days.market_id
    where
        fct_forecasts.horizon_hours = 168
        and fct_market_days.bid_ask_spread is not null

),

nearest as (

    select
        first_outcome_price,
        first_outcome_won,
        bid_ask_spread
    from paired
    where seconds_apart <= 12 * 3600
    qualify row_number() over (partition by forecast_id order by seconds_apart) = 1

)

select
    case
        when bid_ask_spread <= 0.02 then 'a. up to 2 cents'
        when bid_ask_spread <= 0.1 then 'b. 2 to 10 cents'
        when bid_ask_spread <= 0.5 then 'c. 10 to 50 cents'
        else 'd. over 50 cents'
    end as spread,
    count(*) as forecasts,
    round(avg(first_outcome_price), 3) as avg_price,
    round(avg(first_outcome_won), 3) as share_won,
    round(avg(cast(abs(first_outcome_price - 0.5) < 0.05 as int)), 3) as near_even,
    round(avg(power(first_outcome_price - first_outcome_won, 2)), 4) as brier_score
from nearest
group by 1
order by 1

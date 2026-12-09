-- How many decisively resolved markets get a forecast at each horizon? A market
-- needs price history reaching back far enough: one that traded for only a few
-- days has no 7-day forecast, so the 7-day results describe longer markets.
-- Run it with the Explore workflow (analysis: forecast_coverage).

with

decisive as (

    select market_id
    from {{ ref('dim_markets') }}
    where resolution_type = 'decisive'

),

with_history as (

    select distinct market_id
    from {{ ref('stg_polymarket__price_history') }}

),

totals as (

    select
        count(*) as decisive_markets,
        count(with_history.market_id) as with_price_history
    from decisive
    left join with_history on decisive.market_id = with_history.market_id

)

select
    fct_forecasts.horizon_hours,
    totals.decisive_markets,
    totals.with_price_history,
    count(*) as with_forecast,
    round(count(*) / totals.decisive_markets, 3) as share_of_decisive
from {{ ref('fct_forecasts') }} as fct_forecasts
cross join totals
group by fct_forecasts.horizon_hours, totals.decisive_markets, totals.with_price_history
order by fct_forecasts.horizon_hours

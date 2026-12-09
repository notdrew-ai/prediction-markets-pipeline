-- A week before the close, first outcomes priced 40-50% won only ~30% of the
-- time (calibration_buckets, 12-09), while every other bucket sits within a few
-- points. Which markets are they? Splits those forecasts by the slug's first
-- word (a rough category: nba, epl, will, ...), with how often the price had
-- never moved before the forecast (a price that never moved may be a starting
-- value, not anyone's forecast). Run it with the Explore workflow (analysis:
-- week_ahead_40_50).

with

forecasts as (

    select
        fct_forecasts.market_id,
        fct_forecasts.priced_at,
        fct_forecasts.first_outcome_price,
        fct_forecasts.first_outcome_won,
        dim_markets.is_yes_no,
        split(coalesce(dim_markets.event_slug, dim_markets.market_slug), '-')[0] as slug_prefix
    from {{ ref('fct_forecasts') }} as fct_forecasts
    inner join {{ ref('dim_markets') }} as dim_markets
        on fct_forecasts.market_id = dim_markets.market_id
    where fct_forecasts.horizon_hours = 168 and fct_forecasts.price_bucket = 4

),

prices_so_far as (

    select
        forecasts.market_id,
        count(distinct price_points.price) as distinct_prices
    from forecasts
    inner join {{ ref('stg_polymarket__price_history') }} as price_points
        on
            forecasts.market_id = price_points.market_id
            and forecasts.priced_at >= price_points.priced_at
    group by forecasts.market_id

)

select
    forecasts.slug_prefix,
    count(*) as forecasts,
    round(avg(forecasts.first_outcome_price), 3) as avg_price,
    round(avg(forecasts.first_outcome_won), 3) as share_won,
    round(avg(cast(prices_so_far.distinct_prices = 1 as int)), 3) as never_moved,
    round(avg(cast(forecasts.is_yes_no as int)), 3) as yes_no
from forecasts
inner join prices_so_far on forecasts.market_id = prices_so_far.market_id
group by forecasts.slug_prefix
-- dbt show adds its own row limit, so there's none here.
order by forecasts desc

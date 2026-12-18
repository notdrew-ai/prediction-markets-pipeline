-- Grain: one row per decisively resolved market per horizon (24 hours and 7 days
-- before the close). The forecast is the first outcome's stored price at the last
-- 12-hour point at least that long before the close. A point more than 12 hours
-- older than the horizon doesn't count, so every forecast sits between H and
-- H + 12 hours before the close; a market with no point there has no forecast at
-- that horizon. Split (50/50) resolutions are left out. Method: ADR 0007.

with

resolutions as (

    select
        market_id,
        first_outcome_token_id,
        closed_at,
        cast(winning_outcome_position = 1 as int) as first_outcome_won
    from {{ ref('int_polymarket__market_resolutions') }}
    where
        resolution_type = 'decisive'
        and closed_at is not null
        and first_outcome_token_id is not null

),

price_points as (

    select
        market_id,
        token_id,
        priced_at,
        price
    from {{ ref('stg_polymarket__price_history') }}

),

horizons as (

    select explode(array(24, 168)) as horizon_hours

),

points_before_close as (

    select
        resolutions.market_id,
        resolutions.first_outcome_won,
        price_points.priced_at,
        price_points.price,
        (unix_timestamp(resolutions.closed_at) - unix_timestamp(price_points.priced_at))
        / 3600.0 as hours_before_close
    from resolutions
    inner join price_points
        on
            resolutions.market_id = price_points.market_id
            and resolutions.first_outcome_token_id = price_points.token_id

),

at_horizons as (

    select
        horizons.horizon_hours,
        points_before_close.market_id,
        points_before_close.first_outcome_won,
        points_before_close.priced_at,
        points_before_close.price,
        points_before_close.hours_before_close
    from points_before_close
    inner join horizons
        on
            points_before_close.hours_before_close >= horizons.horizon_hours
            and points_before_close.hours_before_close < horizons.horizon_hours + 12
    qualify row_number() over (
        partition by points_before_close.market_id, horizons.horizon_hours
        order by points_before_close.priced_at desc
    ) = 1

)

select
    concat_ws('|', market_id, cast(horizon_hours as string)) as forecast_id,
    market_id,
    horizon_hours,
    priced_at,
    round(hours_before_close, 2) as hours_before_close,
    price as first_outcome_price,
    first_outcome_won,
    -- This forecast's share of the Brier score, which is the mean over forecasts.
    power(price - first_outcome_won, 2) as squared_error,
    -- 10-point price buckets for calibration charts: 0 = 0-10%, ..., 9 = 90-100%.
    cast(least(floor(price * 10), 9) as int) as price_bucket
from at_horizons

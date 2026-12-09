-- Every forecast must come from between its horizon and 12 hours earlier
-- (ADR 0007). Returns the rows that don't, so the test passes when it's empty.
-- hours_before_close is rounded to 2 decimals, hence the small tolerance.

select
    forecast_id,
    horizon_hours,
    hours_before_close
from {{ ref('fct_forecasts') }}
where
    hours_before_close < horizon_hours
    or hours_before_close > horizon_hours + 12

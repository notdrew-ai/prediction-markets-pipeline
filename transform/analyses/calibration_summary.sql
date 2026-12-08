-- How good were the forecasts? The Brier score per horizon (lower is better;
-- always saying 50% scores 0.25), next to a baseline that forecasts the share of
-- first outcomes that won for every market, and the skill score (1 - brier /
-- baseline; above 0 beats the baseline). Yes/No questions are shown apart from
-- the rest (ADR 0007). Run it with the Explore workflow (analysis:
-- calibration_summary).

with

forecasts as (

    select
        fct_forecasts.horizon_hours,
        case when dim_markets.is_yes_no then 'yes/no' else 'other' end as market_kind,
        fct_forecasts.first_outcome_won,
        fct_forecasts.squared_error
    from {{ ref('fct_forecasts') }} as fct_forecasts
    inner join {{ ref('dim_markets') }} as dim_markets
        on fct_forecasts.market_id = dim_markets.market_id

),

scored as (

    select
        horizon_hours,
        coalesce(market_kind, 'all') as market_kind,
        count(*) as forecasts,
        avg(squared_error) as brier_score,
        avg(first_outcome_won) * (1 - avg(first_outcome_won)) as baseline_brier
    from forecasts
    group by grouping sets ((horizon_hours, market_kind), (horizon_hours))

)

select
    horizon_hours,
    market_kind,
    forecasts,
    round(brier_score, 4) as brier_score,
    round(baseline_brier, 4) as baseline_brier,
    round(1 - brier_score / baseline_brier, 3) as skill_score
from scored
order by horizon_hours, market_kind

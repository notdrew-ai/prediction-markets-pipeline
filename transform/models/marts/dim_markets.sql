-- Grain: one row per market we know about: every market in the daily snapshot
-- (at the volume cutoff) plus the closed markets from the one-time backfill
-- (ADR 0005). Described by its latest snapshot when there is one, otherwise by
-- its closed-state row, and, once known, how it resolved.

with

market_days as (

    select * from {{ ref('int_polymarket__market_days') }}

),

resolutions as (

    select * from {{ ref('int_polymarket__market_resolutions') }}

),

latest_day as (

    select *
    from market_days
    qualify row_number() over (partition by market_id order by snapshot_date desc) = 1

),

coverage as (

    select
        market_id,
        min(snapshot_date) as first_snapshot_date,
        max(snapshot_date) as last_snapshot_date,
        count(*) as snapshot_days
    from market_days
    group by market_id

),

markets as (

    select market_id from latest_day
    union distinct
    select market_id from resolutions

)

select
    markets.market_id,
    coalesce(latest_day.question, resolutions.question) as question,
    coalesce(latest_day.market_slug, resolutions.market_slug) as market_slug,
    coalesce(latest_day.event_id, resolutions.event_id) as event_id,
    coalesce(latest_day.event_slug, resolutions.event_slug) as event_slug,
    coalesce(latest_day.is_neg_risk, resolutions.is_neg_risk) as is_neg_risk,
    coalesce(latest_day.sports_market_type, resolutions.sports_market_type)
        as sports_market_type,
    coalesce(latest_day.outcomes, resolutions.outcomes) as outcomes,
    -- Yes/No questions vs everything else (team vs team, over/under, ...): the
    -- first outcome means "Yes" in one and an arbitrary side in the other.
    coalesce(
        coalesce(latest_day.outcomes, resolutions.outcomes) = array('Yes', 'No'), false
    ) as is_yes_no,
    coalesce(latest_day.starts_at, resolutions.starts_at) as starts_at,
    coalesce(latest_day.ends_at, resolutions.ends_at) as ends_at,
    resolutions.first_outcome_token_id,
    coverage.market_id is not null as in_daily_snapshot,
    coverage.first_snapshot_date,
    coverage.last_snapshot_date,
    coalesce(coverage.snapshot_days, 0) as snapshot_days,
    resolutions.volume_usd as final_volume_usd,
    resolutions.closed_at,
    resolutions.uma_resolution_status,
    resolutions.resolution_type,
    resolutions.winning_outcome,
    resolutions.resolution_source,
    coalesce(resolutions.is_settled, false) as is_resolved
from markets
left join latest_day on markets.market_id = latest_day.market_id
left join coverage on markets.market_id = coverage.market_id
left join resolutions on markets.market_id = resolutions.market_id

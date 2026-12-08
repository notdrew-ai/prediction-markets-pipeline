-- Grain: one row per market that has been in the daily snapshot (at the volume
-- cutoff), described by its latest snapshot and, once known, how it resolved.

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

)

select
    latest_day.market_id,
    latest_day.question,
    latest_day.market_slug,
    latest_day.event_id,
    latest_day.event_slug,
    latest_day.is_neg_risk,
    latest_day.outcomes,
    latest_day.ends_at,
    coverage.first_snapshot_date,
    coverage.last_snapshot_date,
    coverage.snapshot_days,
    resolutions.closed_at,
    resolutions.uma_resolution_status,
    resolutions.resolution_type,
    resolutions.winning_outcome,
    coalesce(resolutions.is_settled, false) as is_resolved
from latest_day
inner join coverage on latest_day.market_id = coverage.market_id
left join resolutions on latest_day.market_id = resolutions.market_id

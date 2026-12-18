-- Grain: one row per outcome token per price point, 12 hours apart for resolved
-- markets (fidelity_minutes = 720). If a token was fetched more than once, the
-- latest fetch wins, so one token's series comes from one source: the CLOB, whose
-- points sit seconds after each 12-hour mark, or the Data API v2, whose points sit
-- on it (ADR 0009).

with

source as (

    select * from {{ source('polymarket', 'price_history') }}

),

fetches as (

    select
        _run_id,
        _ingested_at,
        get_json_object(payload, '$.market_id') as market_id,
        get_json_object(payload, '$.token_id') as token_id,
        try_cast(get_json_object(payload, '$.fidelity_minutes') as int) as fidelity_minutes,
        from_json(
            get_json_object(payload, '$.history'), 'array<struct<t: bigint, p: double>>'
        ) as price_series
    from source

),

latest_fetch as (

    select *
    from fetches
    qualify row_number() over (
        partition by token_id
        order by _ingested_at desc, _run_id desc
    ) = 1

),

points as (

    select
        market_id,
        token_id,
        fidelity_minutes,
        _run_id,
        _ingested_at,
        explode(price_series) as point
    from latest_fetch

),

deduplicated as (

    select
        points.market_id,
        points.token_id,
        timestamp_seconds(points.point.t) as priced_at,
        points.point.p as price,
        points.fidelity_minutes,
        points._run_id,
        points._ingested_at
    from points
    qualify row_number() over (
        partition by points.token_id, points.point.t
        order by points.point.p
    ) = 1

)

select
    concat_ws('|', token_id, cast(unix_timestamp(priced_at) as string)) as price_point_id,
    *
from deduplicated

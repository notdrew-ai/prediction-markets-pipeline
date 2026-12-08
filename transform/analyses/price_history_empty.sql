-- Which fetched histories came back empty, and why? Points are 12 hours apart,
-- so a market that opened and closed between two points has none; that is
-- expected. A market that traded for days but came back empty soon after it
-- closed would mean the history isn't ready yet when we ask. Rows split markets
-- by how long they traded and how soon after the close they were fetched. Run
-- it with the Explore workflow (analysis: price_history_empty).

with

fetches as (

    select
        get_json_object(payload, '$.market_id') as market_id,
        cast(_ingested_at as timestamp) as fetched_at,
        size(
            from_json(
                get_json_object(payload, '$.history'), 'array<struct<t: bigint, p: double>>'
            )
        ) = 0 as is_empty
    from {{ source('polymarket', 'price_history') }}

),

starts as (

    select
        market_id,
        min(starts_at) as starts_at
    from {{ ref('stg_polymarket__markets') }}
    group by market_id

),

labeled as (

    select
        fetches.is_empty,
        case
            when starts.starts_at is null then '? unknown'
            when dim_markets.closed_at < starts.starts_at + interval 12 hours then 'a. under 12h'
            when dim_markets.closed_at < starts.starts_at + interval 2 days then 'b. 12h to 2d'
            else 'c. over 2d'
        end as traded_for,
        case
            when fetches.fetched_at < dim_markets.closed_at + interval 2 hours then 'a. within 2h'
            when fetches.fetched_at < dim_markets.closed_at + interval 1 day then 'b. 2h to 1d'
            else 'c. over 1d'
        end as fetched_after_close
    from fetches
    inner join {{ ref('dim_markets') }} as dim_markets
        on fetches.market_id = dim_markets.market_id
    left join starts
        on fetches.market_id = starts.market_id

)

select
    traded_for,
    fetched_after_close,
    count(*) as fetches,
    count_if(is_empty) as empty,
    round(avg(cast(is_empty as int)), 3) as share_empty
from labeled
group by traded_for, fetched_after_close
order by traded_for, fetched_after_close

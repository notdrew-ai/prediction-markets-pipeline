-- How many markets in the latest snapshot would each lifetime-volume cutoff keep?
-- Used to choose the daily ingest filter (the full open set was 127,026 markets
-- on 2026-11-30, and most of them have never traded).

with markets as (

    select * from {{ ref('stg_polymarket__markets') }}

),

latest_date as (

    select max(ingest_date) as ingest_date from markets

),

latest as (

    select markets.*
    from markets
    inner join latest_date on markets.ingest_date = latest_date.ingest_date

)

select
    count(*) as markets,
    count_if(volume_usd is null) as no_volume_field,
    count_if(volume_usd > 0) as volume_gt_0,
    count_if(volume_usd >= 100) as volume_ge_100,
    count_if(volume_usd >= 1000) as volume_ge_1k,
    count_if(volume_usd >= 10000) as volume_ge_10k,
    count_if(volume_usd >= 100000) as volume_ge_100k,
    round(sum(volume_usd), 0) as total_volume_usd,
    round(sum(case when volume_usd >= 1000 then volume_usd end) / sum(volume_usd), 4)
        as share_of_volume_ge_1k,
    round(sum(case when volume_usd >= 10000 then volume_usd end) / sum(volume_usd), 4)
        as share_of_volume_ge_10k
from latest

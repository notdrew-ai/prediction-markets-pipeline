-- How many markets, and how much of the traded volume, does each lifetime-volume
-- cutoff keep in the latest snapshot? Used to choose the daily ingest filter
-- (the full open set was 127,026 markets on 2026-11-30, and 70% have never traded).
-- One row per cutoff, so the output stays readable.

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

),

totals as (

    select
        count(*) as all_markets,
        sum(latest.volume_usd) as all_volume_usd
    from latest

),

cutoffs as (

    select explode(array(1, 100, 1000, 10000, 100000)) as min_volume_usd

)

select
    cutoffs.min_volume_usd,
    count(latest.market_id) as markets_kept,
    round(count(latest.market_id) / totals.all_markets, 4) as share_of_markets,
    round(coalesce(sum(latest.volume_usd), 0) / totals.all_volume_usd, 4) as share_of_volume
from cutoffs
cross join totals
left join latest on latest.volume_usd >= cutoffs.min_volume_usd
group by cutoffs.min_volume_usd, totals.all_markets, totals.all_volume_usd
order by cutoffs.min_volume_usd

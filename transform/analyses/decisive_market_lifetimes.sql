-- How long were decisively resolved markets open, and how many have their price
-- history? Price history is only fetched for markets open for at least a day
-- (ADR 0006), because the shortest forecast horizon is 24 hours (ADR 0007).
-- Opening times come from staging, so this also runs before dim_markets has
-- them. Run it with the Explore workflow (analysis: decisive_market_lifetimes).

with

opened as (

    select
        market_id,
        min(starts_at) as starts_at
    from {{ ref('stg_polymarket__markets') }}
    group by market_id

),

with_history as (

    select distinct market_id
    from {{ ref('stg_polymarket__price_history') }}

),

lifetimes as (

    select
        dim_markets.market_id,
        case
            when opened.starts_at is null or dim_markets.closed_at is null then '? unknown'
            when dim_markets.closed_at < opened.starts_at + interval 1 day then 'a. under 1 day'
            when dim_markets.closed_at < opened.starts_at + interval 7 days then 'b. 1 to 7 days'
            when dim_markets.closed_at < opened.starts_at + interval 30 days then 'c. 7 to 30 days'
            else 'd. over 30 days'
        end as open_for
    from {{ ref('dim_markets') }} as dim_markets
    left join opened on dim_markets.market_id = opened.market_id
    where dim_markets.resolution_type = 'decisive'

)

select
    lifetimes.open_for,
    count(*) as markets,
    count(with_history.market_id) as with_history,
    round(count(*) / sum(count(*)) over (), 3) as share_of_markets
from lifetimes
left join with_history on lifetimes.market_id = with_history.market_id
group by lifetimes.open_for
order by lifetimes.open_for

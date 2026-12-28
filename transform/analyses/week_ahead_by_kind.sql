-- week_ahead_40_50 splits a week-ahead miss by the slug's first word, which is the
-- league. This splits the same forecasts (first outcomes priced 40-50% a week before
-- the close) by what the market asks: sports_market_type, with draws apart from match
-- winners. The kinds are soccer's: a league is soccer if its matches have a market on
-- ending in a draw. Its kinds with fewer than 1,000 of these forecasts, other sports,
-- and markets that aren't about a game are one row each, so the rows add up to the
-- whole bucket. One match has many of these markets and they aren't independent, so
-- it counts matches too (the slug up to its date).
-- Run it with the Explore workflow (analysis: week_ahead_by_kind).

with

markets as (

    select
        market_id,
        sports_market_type,
        lower(question) like '%end in a draw%' as asks_for_a_draw,
        split(coalesce(event_slug, market_slug), '-')[0] as league,
        regexp_extract(market_slug, '^(.+?-[0-9]{4}-[0-9]{2}-[0-9]{2})', 1) as match_slug
    from {{ ref('dim_markets') }}

),

soccer_leagues as (

    select distinct league
    from markets
    where sports_market_type = 'moneyline' and asks_for_a_draw

),

forecasts as (

    select
        case
            when soccer_leagues.league is null and markets.sports_market_type is null then null
            when soccer_leagues.league is null then 'other sports'
            when markets.sports_market_type is null then 'no kind given'
            when markets.sports_market_type = 'moneyline' and markets.asks_for_a_draw then 'draw'
            when markets.sports_market_type = 'moneyline' then 'match winner'
            else replace(replace(markets.sports_market_type, 'soccer_', ''), '_', ' ')
        end as kind,
        soccer_leagues.league is not null as is_soccer,
        nullif(markets.match_slug, '') as match_slug,
        fct_forecasts.first_outcome_price,
        fct_forecasts.first_outcome_won
    from {{ ref('fct_forecasts') }} as fct_forecasts
    inner join markets on fct_forecasts.market_id = markets.market_id
    left join soccer_leagues on markets.league = soccer_leagues.league
    where fct_forecasts.horizon_hours = 168 and fct_forecasts.price_bucket = 4

),

named as (

    select
        is_soccer,
        case
            when kind is null then 'not about a game'
            when count(*) over (partition by is_soccer, kind) < 1000 then 'smaller soccer kinds'
            else kind
        end as kind,
        match_slug,
        first_outcome_price,
        first_outcome_won
    from forecasts

)

select
    case
        when grouping(is_soccer) = 1 then 'the whole bucket'
        when grouping(kind) = 1 and is_soccer then 'soccer, all of it'
        else kind
    end as what,
    count(*) as forecasts,
    count(distinct match_slug) as matches,
    round(100 * avg(first_outcome_price), 1) as avg_price,
    round(100 * avg(first_outcome_won), 1) as won,
    round(100 * (avg(first_outcome_price) - avg(first_outcome_won)), 1) as missed_by
from named
group by grouping sets ((is_soccer, kind), (is_soccer), ())
having not (grouping(is_soccer) = 0 and grouping(kind) = 1 and not is_soccer)
-- dbt show adds its own row limit, so there's none here.
order by forecasts desc

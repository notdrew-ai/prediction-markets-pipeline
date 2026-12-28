-- week_ahead_40_50 splits a week-ahead miss by the slug's first word, which is the
-- league. This splits the same forecasts (first outcomes priced 40-50% a week before
-- the close) by what the market asks: sports_market_type, with draws apart from match
-- winners. The kinds have the same names in every sport, so soccer comes first: a
-- league is soccer if its matches have a market on ending in a draw. One match has
-- many of these markets and they aren't independent, so it counts matches too (the
-- slug up to its date). Kinds under 100 forecasts are added up. The last row is the
-- whole bucket, as in calibration_buckets. Run it with the Explore workflow
-- (analysis: week_ahead_by_kind).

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
            when soccer_leagues.league is not null then '1 soccer'
            when markets.sports_market_type is not null then '2 other sports'
            else '3 no kind given'
        end as sport,
        case
            when markets.sports_market_type = 'moneyline' and markets.asks_for_a_draw then 'draw'
            when markets.sports_market_type = 'moneyline' then 'match winner'
            else coalesce(markets.sports_market_type, '-')
        end as kind,
        nullif(markets.match_slug, '') as match_slug,
        fct_forecasts.first_outcome_price,
        fct_forecasts.first_outcome_won
    from {{ ref('fct_forecasts') }} as fct_forecasts
    inner join markets on fct_forecasts.market_id = markets.market_id
    left join soccer_leagues on markets.league = soccer_leagues.league
    where fct_forecasts.horizon_hours = 168 and fct_forecasts.price_bucket = 4

),

sized as (

    select
        *,
        count(*) over (partition by sport, kind) as of_its_kind
    from forecasts

),

named as (

    select
        sport,
        case when of_its_kind >= 100 then kind else '(kinds under 100)' end as kind,
        match_slug,
        first_outcome_price,
        first_outcome_won
    from sized

)

select
    coalesce(sport, '4 all') as sport,
    coalesce(kind, '(all)') as kind,
    count(*) as forecasts,
    count(distinct match_slug) as matches,
    round(100 * avg(first_outcome_price), 1) as avg_price,
    round(100 * avg(first_outcome_won), 1) as won,
    round(100 * (avg(first_outcome_price) - avg(first_outcome_won)), 1) as missed_by
from named
group by grouping sets ((sport, kind), (sport), ())
-- dbt show adds its own row limit, so there's none here.
order by sport asc, forecasts desc

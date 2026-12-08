-- How the markets in the snapshot have ended so far: one row per resolution type
-- (null = not refetched yet, which mostly means still open). Run it with the
-- Explore workflow (analysis: resolution_mix).

select
    coalesce(resolution_type, 'not refetched') as resolution_type,
    count(*) as markets,
    round(count(*) / sum(count(*)) over (), 3) as share_of_markets,
    sum(snapshot_days) as market_days
from {{ ref('dim_markets') }}
group by resolution_type
order by markets desc

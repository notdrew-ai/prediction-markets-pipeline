-- closedTime arrives in several formats (0 to 6 decimal places on the seconds).
-- A format the cast can't read would quietly turn into a missing close, so this
-- returns every closedTime that is present but doesn't parse. A closedTime that
-- is missing altogether is the API's gap (104 of 1,168,426 closed markets in the
-- 12-08 backfill); the 99.9% test on stg_polymarket__markets.closed_at covers it.

select
    get_json_object(payload, '$.id') as market_id,
    get_json_object(payload, '$.closedTime') as closed_time
from {{ source('polymarket', 'markets') }}
where
    get_json_object(payload, '$.closedTime') is not null
    and try_cast(get_json_object(payload, '$.closedTime') as timestamp) is null

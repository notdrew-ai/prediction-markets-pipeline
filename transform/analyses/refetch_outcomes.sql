-- What the resolution capture has recorded: markets refetched by id per day,
-- how many had closed, and how many had a final result (the rule the refetch
-- step uses to stop asking). Run it with the Explore workflow
-- (analysis: refetch_outcomes).

with

refetched as (

    select
        ingest_date,
        is_closed,
        uma_resolution_status,
        outcome_prices_raw
    from {{ ref('stg_polymarket__markets') }}
    where _endpoint = 'markets_by_id'

)

select
    ingest_date,
    count(*) as markets_refetched,
    count_if(is_closed) as closed,
    count_if(is_closed and uma_resolution_status = 'resolved') as uma_resolved,
    count_if(
        is_closed
        and size(outcome_prices_raw) > 0
        and forall(outcome_prices_raw, price -> try_cast(price as double) in (0, 1))
    ) as prices_settled,
    count_if(
        is_closed
        and (
            uma_resolution_status = 'resolved'
            or (
                size(outcome_prices_raw) > 0
                and forall(outcome_prices_raw, price -> try_cast(price as double) in (0, 1))
            )
        )
    ) as settled
from refetched
group by ingest_date
order by ingest_date

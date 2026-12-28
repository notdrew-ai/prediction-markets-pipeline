-- Grain: one row per closed market we know about, from its latest closed-state
-- row: the daily refetch of markets that left the open snapshot (markets_by_id)
-- or the one-time backfill of markets that closed earlier (markets_closed,
-- ADR 0005). "Settled" is the same rule the daily refetch step uses to stop
-- asking (pm_pipeline.sources.polymarket.is_settled): closed, and either UMA
-- says resolved or every outcome price is exactly 0 or 1.

with

closed_rows as (

    select *
    from {{ ref('stg_polymarket__markets') }}
    where _endpoint in ('markets_by_id', 'markets_closed')

),

latest as (

    select *
    from closed_rows
    qualify row_number() over (
        partition by market_id
        order by _ingested_at desc, _run_id desc
    ) = 1

),

priced as (

    select
        market_id,
        question,
        market_slug,
        event_id,
        event_slug,
        is_neg_risk,
        sports_market_type,
        starts_at,
        ends_at,
        volume_usd,
        -- The first outcome's CLOB token: the key for its price history.
        try_element_at(clob_token_ids, 1) as first_outcome_token_id,
        closed_at,
        uma_resolution_status,
        is_closed,
        outcomes,
        transform(outcome_prices_raw, price -> try_cast(price as double)) as final_prices,
        _endpoint as resolution_source,
        _ingested_at as refetched_at
    from latest

),

settled as (

    select
        *,
        coalesce(
            is_closed
            and (
                uma_resolution_status = 'resolved'
                or (size(final_prices) > 0 and forall(final_prices, price -> price in (0, 1)))
            ),
            false
        ) as is_settled,
        size(filter(final_prices, price -> price = 1)) as winning_outcomes,
        size(filter(final_prices, price -> price = 0)) as losing_outcomes
    from priced

),

classified as (

    select
        *,
        case
            when not is_settled then 'unsettled'
            when winning_outcomes = 1 and losing_outcomes = size(final_prices) - 1
                then 'decisive'
            when forall(final_prices, price -> price = 0.5) then 'split'
            else 'other'
        end as resolution_type
    from settled

)

select
    market_id,
    question,
    market_slug,
    event_id,
    event_slug,
    is_neg_risk,
    sports_market_type,
    starts_at,
    ends_at,
    volume_usd,
    first_outcome_token_id,
    closed_at,
    uma_resolution_status,
    is_settled,
    -- decisive: one outcome paid 1, the rest 0. split: every outcome paid 0.5.
    resolution_type,
    case
        when resolution_type = 'decisive'
            then cast(array_position(final_prices, cast(1 as double)) as int)
    end as winning_outcome_position,
    case
        when resolution_type = 'decisive'
            then try_element_at(
                outcomes, cast(array_position(final_prices, cast(1 as double)) as int)
            )
    end as winning_outcome,
    outcomes,
    final_prices,
    -- markets_by_id: caught by the daily refetch. markets_closed: from the backfill.
    resolution_source,
    refetched_at
from classified

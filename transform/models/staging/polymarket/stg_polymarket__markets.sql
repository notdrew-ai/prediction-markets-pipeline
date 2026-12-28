-- Grain: one row per market per ingest date per endpoint (the latest run wins).
-- The endpoint is part of the grain: a market can be in the morning's open
-- snapshot and refetched by id the same day after it closes. Both rows matter.
-- Staging only renames, casts and parses. No business logic lives here.
-- try_cast returns NULL instead of failing the build; the not_null tests in
-- _polymarket__models.yml then catch any field the API changed under us.

with

source as (

    select * from {{ source('polymarket', 'markets') }}

),

parsed as (

    select
        _run_id,
        _ingested_at,
        _endpoint,
        to_date(_ingested_at) as ingest_date,
        get_json_object(payload, '$.id') as market_id,
        get_json_object(payload, '$.conditionId') as condition_id,
        get_json_object(payload, '$.slug') as market_slug,
        get_json_object(payload, '$.question') as question,
        -- Markets carry no category field (checked on live data); grouping comes
        -- from the parent event. Multi-outcome events are sets of yes/no markets.
        get_json_object(payload, '$.events[0].id') as event_id,
        get_json_object(payload, '$.events[0].slug') as event_slug,
        try_cast(get_json_object(payload, '$.negRisk') as boolean) as is_neg_risk,
        -- What a sports market asks: moneyline, totals, spreads, ... Null elsewhere.
        get_json_object(payload, '$.sportsMarketType') as sports_market_type,
        get_json_object(payload, '$.umaResolutionStatus') as uma_resolution_status,
        -- outcomes / outcomePrices / clobTokenIds arrive as JSON text inside the JSON
        from_json(get_json_object(payload, '$.outcomes'), 'array<string>') as outcomes,
        from_json(get_json_object(payload, '$.outcomePrices'), 'array<string>')
            as outcome_prices_raw,
        from_json(get_json_object(payload, '$.clobTokenIds'), 'array<string>') as clob_token_ids,
        try_cast(get_json_object(payload, '$.volumeNum') as double) as volume_usd,
        try_cast(get_json_object(payload, '$.volume24hr') as double) as volume_24h_usd,
        try_cast(get_json_object(payload, '$.liquidityNum') as double) as liquidity_usd,
        try_cast(get_json_object(payload, '$.lastTradePrice') as decimal(10, 6))
            as last_trade_price,
        try_cast(get_json_object(payload, '$.bestBid') as decimal(10, 6)) as best_bid,
        try_cast(get_json_object(payload, '$.bestAsk') as decimal(10, 6)) as best_ask,
        try_cast(get_json_object(payload, '$.active') as boolean) as is_active,
        try_cast(get_json_object(payload, '$.closed') as boolean) as is_closed,
        try_cast(get_json_object(payload, '$.archived') as boolean) as is_archived,
        try_cast(get_json_object(payload, '$.startDate') as timestamp) as starts_at,
        -- endDate is the *scheduled* end; markets often close earlier.
        try_cast(get_json_object(payload, '$.endDate') as timestamp) as ends_at,
        -- closedTime uses another format ('2025-10-06 15:05:57+00', 1–6 decimal places
        -- on seconds when present). A not_null test checks this cast on real data.
        try_cast(get_json_object(payload, '$.closedTime') as timestamp) as closed_at,
        try_cast(get_json_object(payload, '$.updatedAt') as timestamp) as source_updated_at
    from source

),

deduplicated as (

    select *
    from parsed
    qualify row_number() over (
        partition by market_id, ingest_date, _endpoint
        order by _ingested_at desc, _run_id desc
    ) = 1

)

select
    *,
    concat_ws('|', market_id, cast(ingest_date as string), _endpoint) as market_snapshot_id
from deduplicated

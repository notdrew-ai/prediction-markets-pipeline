"""Decide which markets to refetch by id, so the pipeline captures how they resolved.

The daily job snapshots open markets. A market drops out of that snapshot when
it closes, so its final state (close time, resolution status, settled prices)
never arrives on its own. After each full open snapshot is loaded, the job:

1. asks the raw table which markets were open in an earlier snapshot, at or
   above the volume cutoff that snapshot used, but are missing from today's
   run and haven't been captured as settled yet,
2. fetches those markets by id (see sources.polymarket.iter_markets_by_id),
3. lands them like any other run, under the `markets_by_id` endpoint.

The rule heals itself: a missed day is caught up the next day, and a market
that closed but isn't resolved yet (a UMA proposal or dispute) is fetched
again each day until it settles, or until `max_age_days` after it was last
seen open. The SQL reads the raw table directly because it runs before dbt
builds anything in the same job.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from pm_pipeline.load import SCHEMA, TABLE, Warehouse, checked_identifier

RUN_ID_RE = re.compile(r"\d{8}T\d{6}Z")
MARKET_ID_RE = re.compile(r"\d{1,18}")
BY_ID_ENDPOINT = "markets_by_id"


class RefetchError(RuntimeError):
    """The open run can't anchor a refetch (missing or sampled)."""


@dataclass(frozen=True)
class OpenRun:
    run_id: str
    rows: int
    volume_min: float


@dataclass(frozen=True)
class PendingMarkets:
    open_run: OpenRun
    ids: list[int]


def raw_table(catalog: str) -> str:
    return f"{checked_identifier(catalog)}.{SCHEMA}.{TABLE}"


def open_run_statement(catalog: str) -> str:
    """Row count and request settings of one open-market run in the raw table."""
    return f"""
select
    count(*) as row_count,
    max(get_json_object(_request_params, '$.max_pages')) as max_pages,
    max(try_cast(get_json_object(_request_params, '$.volume_num_min') as double))
        as volume_min
from {raw_table(catalog)}
where _endpoint = 'markets_open' and _run_id = :open_run_id
"""  # noqa: S608 - the table name is validated; values are bound as parameters


def pending_statement(catalog: str) -> str:
    """Markets seen open (at/above the cutoff) recently, missing now, not settled."""
    table = raw_table(catalog)
    return f"""
with open_rows as (
    select
        get_json_object(payload, '$.id') as market_id,
        _run_id,
        to_date(_ingested_at) as ingest_date,
        try_cast(get_json_object(payload, '$.volumeNum') as double) as volume_usd
    from {table}
    where _endpoint = 'markets_open'
        and _ingested_at >= date_sub(current_date(), cast(:max_age_days as int))
),

last_seen_open as (
    select market_id, max(ingest_date) as last_open_date
    from open_rows
    where volume_usd >= :volume_min
    group by market_id
),

this_run as (
    select market_id from open_rows where _run_id = :open_run_id
),

refetched as (
    select
        get_json_object(payload, '$.id') as market_id,
        get_json_object(payload, '$.closed') = 'true' as is_closed,
        get_json_object(payload, '$.umaResolutionStatus') as uma_resolution_status,
        from_json(get_json_object(payload, '$.outcomePrices'), 'array<string>')
            as outcome_prices
    from {table}
    -- Refetched markets, and markets from the one-time closed-market backfill.
    where _endpoint in ('{BY_ID_ENDPOINT}', 'markets_closed')
),

-- Same rule as sources.polymarket.is_settled: closed, and either UMA says
-- resolved or every outcome price is exactly 0 or 1.
settled as (
    select market_id
    from refetched
    where is_closed
        and (
            uma_resolution_status = 'resolved'
            or (
                size(outcome_prices) > 0
                and forall(outcome_prices, price -> try_cast(price as double) in (0, 1))
            )
        )
)

select last_seen_open.market_id
from last_seen_open
left anti join this_run on last_seen_open.market_id = this_run.market_id
left anti join settled on last_seen_open.market_id = settled.market_id
order by try_cast(last_seen_open.market_id as bigint)
"""  # noqa: S608 - the table name is validated; values are bound as parameters


def describe_open_run(warehouse: Warehouse, catalog: str, run_id: str) -> OpenRun:
    """Check that run_id is a full open snapshot already in the raw table."""
    if not RUN_ID_RE.fullmatch(run_id):
        raise ValueError(f"Not a run id (expected e.g. 20261201T111800Z): {run_id!r}")
    result = warehouse.query(open_run_statement(catalog), {"open_run_id": run_id})
    row_count, max_pages, volume_min = result.rows[0]
    if not row_count:
        raise RefetchError(f"Open run {run_id} is not in the raw table. Load it first.")
    if max_pages is not None:
        # Against a sample, every market outside the sample would look closed.
        raise RefetchError(
            f"Open run {run_id} was a sample (max_pages={max_pages}). "
            "Refetching needs a full snapshot."
        )
    return OpenRun(run_id=run_id, rows=int(row_count), volume_min=float(volume_min or 0))


def find_pending_markets(
    warehouse: Warehouse, catalog: str, *, open_run_id: str, max_age_days: int = 30
) -> PendingMarkets:
    """Ids to refetch, using the same volume cutoff as the open run."""
    if not 1 <= max_age_days <= 365:
        raise ValueError("max_age_days must be between 1 and 365")
    open_run = describe_open_run(warehouse, catalog, open_run_id)
    result = warehouse.query(
        pending_statement(catalog),
        {
            "open_run_id": open_run.run_id,
            "volume_min": open_run.volume_min,
            "max_age_days": max_age_days,
        },
    )
    ids = []
    for (market_id,) in result.rows:
        if not isinstance(market_id, str) or not MARKET_ID_RE.fullmatch(market_id):
            raise ValueError(f"Unexpected market id in the raw table: {market_id!r}")
        ids.append(int(market_id))
    return PendingMarkets(open_run=open_run, ids=ids)

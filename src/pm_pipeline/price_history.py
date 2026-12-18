"""Decide which resolved markets still need their price history.

Calibration asks "what did the market say a day (or a week) before it closed?".
Markets from the closed-market backfill have no daily snapshots, so that answer
comes from the price history of each market's first outcome token (ADR 0006/0009). This
picks decisively resolved markets from `dim_markets` that have no history yet,
newest close first, up to a cap per run. Every fetched token is stored, even one
with no points. An empty answer is final once it was fetched a day or more after
the close (before that the history may not be ready, so the market is asked
again); a capped run leaves the rest for the next run.

A big work list is fetched in parts, each landed as its own file, and a run
can be given a time budget: once it is spent, no new part starts. What was
fetched is then loaded and the next run carries on, so a slow API or a job
timeout never throws away an hour of fetching.
"""

from __future__ import annotations

import re
import time
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any

from pm_pipeline.landing import LandingResult
from pm_pipeline.load import PRICE_HISTORY_TABLE, SCHEMA, Warehouse, checked_identifier

MARKET_ID_RE = re.compile(r"\d{1,18}")
TOKEN_ID_RE = re.compile(r"\d{1,100}")
PRICE_HISTORY_ENDPOINT = "prices_history"


@dataclass(frozen=True)
class PendingTokens:
    markets: list[tuple[str, str]]  # (market_id, first_outcome_token_id)


# Right after a market closes, the CLOB sometimes has no history for it yet:
# 14 of 214 long-running markets fetched within 2 hours of their close came back
# empty, against 0 of 6,528 fetched later (analysis price_history_empty, 12-08).
# So an empty answer only counts as final once it was fetched this long after
# the close; before that, the market is asked again on a later run.
EMPTY_IS_FINAL_AFTER_HOURS = 24

# The shortest forecast horizon is 24 hours (ADR 0007): a market open for less
# than that can never have a forecast, so its history isn't fetched at all. Most
# resolved markets are short (15-minute crypto, single games), so this keeps the
# work list to the markets calibration can use. Unknown open times are kept.
MIN_HOURS_OPEN = 24


def pending_statement(catalog: str, marts_schema: str, max_markets: int) -> str:
    if not 1 <= max_markets <= 500_000:
        raise ValueError("max_markets must be between 1 and 500,000")
    catalog = checked_identifier(catalog)
    dim_markets = f"{catalog}.{checked_identifier(marts_schema)}.dim_markets"
    fetched = f"{catalog}.{SCHEMA}.{PRICE_HISTORY_TABLE}"
    return f"""
with fetches as (
    select
        get_json_object(payload, '$.market_id') as market_id,
        _ingested_at,
        get_json_object(payload, '$.history[0]') is not null as has_points
    from {fetched}
),

done as (
    select distinct fetches.market_id
    from fetches
    inner join {dim_markets} as closed_markets
        on fetches.market_id = closed_markets.market_id
    where fetches.has_points
        or coalesce(
            fetches._ingested_at
            >= closed_markets.closed_at + interval {EMPTY_IS_FINAL_AFTER_HOURS} hours,
            true
        )
)

select dim_markets.market_id, dim_markets.first_outcome_token_id
from {dim_markets} as dim_markets
left anti join done on dim_markets.market_id = done.market_id
where dim_markets.resolution_type = 'decisive'
    and dim_markets.first_outcome_token_id is not null
    and coalesce(
        dim_markets.closed_at >= dim_markets.starts_at + interval {MIN_HOURS_OPEN} hours,
        true
    )
order by dim_markets.closed_at desc
limit {int(max_markets)}
"""  # noqa: S608 - identifiers are validated; the limit and windows are ints


def find_pending_tokens(
    warehouse: Warehouse, catalog: str, *, marts_schema: str, max_markets: int
) -> PendingTokens:
    result = warehouse.query(pending_statement(catalog, marts_schema, max_markets))
    markets = []
    for market_id, token_id in result.rows:
        if not (isinstance(market_id, str) and MARKET_ID_RE.fullmatch(market_id)):
            raise ValueError(f"Unexpected market id in dim_markets: {market_id!r}")
        if not (isinstance(token_id, str) and TOKEN_ID_RE.fullmatch(token_id)):
            raise ValueError(f"Unexpected token id for market {market_id}: {token_id!r}")
        markets.append((market_id, token_id))
    return PendingTokens(markets=markets)


@dataclass(frozen=True)
class PartsOutcome:
    parts: list[LandingResult] = field(default_factory=list)
    markets_done: int = 0
    stopped_early: bool = False


def fetch_in_parts(
    markets: Sequence[tuple[str, str]],
    *,
    fetch: Callable[[Sequence[tuple[str, str]]], Iterable[dict[str, Any]]],
    land: Callable[[Iterable[dict[str, Any]], int], LandingResult],
    part_size: int,
    time_budget_s: float | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> PartsOutcome:
    """Fetch and land `markets` part by part, numbered from 1.

    The budget is checked before each part after the first, so every run makes
    progress and a part that has started always finishes.
    """
    if part_size < 1:
        raise ValueError("part_size must be at least 1")
    started = clock()
    parts: list[LandingResult] = []
    done = 0
    for start in range(0, len(markets), part_size):
        if parts and time_budget_s is not None and clock() - started >= time_budget_s:
            return PartsOutcome(parts, done, stopped_early=True)
        chunk = markets[start : start + part_size]
        parts.append(land(fetch(chunk), len(parts) + 1))
        done += len(chunk)
    return PartsOutcome(parts, done, stopped_early=False)

"""Decide which resolved markets still need their price history.

Calibration asks "what did the market say a day (or a week) before it closed?".
Markets from the closed-market backfill have no daily snapshots, so that answer
comes from the CLOB price history of each market's first outcome token. This
picks decisively resolved markets from `dim_markets` that have no history row
yet, newest close first, up to a cap per run. Every fetched token is stored,
even one with no points, so nothing is asked for twice; a capped run leaves the
rest for the next run.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from pm_pipeline.load import PRICE_HISTORY_TABLE, SCHEMA, Warehouse, checked_identifier

MARKET_ID_RE = re.compile(r"\d{1,18}")
TOKEN_ID_RE = re.compile(r"\d{1,100}")
PRICE_HISTORY_ENDPOINT = "prices_history"


@dataclass(frozen=True)
class PendingTokens:
    markets: list[tuple[str, str]]  # (market_id, first_outcome_token_id)


def pending_statement(catalog: str, marts_schema: str, max_markets: int) -> str:
    if not 1 <= max_markets <= 500_000:
        raise ValueError("max_markets must be between 1 and 500,000")
    catalog = checked_identifier(catalog)
    dim_markets = f"{catalog}.{checked_identifier(marts_schema)}.dim_markets"
    fetched = f"{catalog}.{SCHEMA}.{PRICE_HISTORY_TABLE}"
    return f"""
with fetched as (
    select distinct get_json_object(payload, '$.market_id') as market_id
    from {fetched}
)

select dim_markets.market_id, dim_markets.first_outcome_token_id
from {dim_markets} as dim_markets
left anti join fetched on dim_markets.market_id = fetched.market_id
where dim_markets.resolution_type = 'decisive'
    and dim_markets.first_outcome_token_id is not null
order by dim_markets.closed_at desc
limit {int(max_markets)}
"""  # noqa: S608 - identifiers are validated; the limit is an int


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

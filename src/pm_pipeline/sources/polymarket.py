"""Polymarket Gamma API: market listings.

Docs: https://docs.polymarket.com (Gamma API, `GET /markets/keyset`).
- Public and read-only: no API key, no account.
- Keyset pagination: pass the previous page's `next_cursor` as `after_cursor`.
  `next_cursor` only appears when a page is full, so no cursor = last page.
- `limit` max is 100. `offset` is rejected with HTTP 422.

Each market is yielded as the API returned it, minus a short list of
account/wallet identifier fields (see DROP_KEYS): no renaming, no type casting.
All cleanup happens later in dbt, where it is tested and versioned, so a bad
transform never forces a re-download.

Note: `endDate` is the *scheduled* end. Markets often close early, so a closed
market can have an endDate months in the future. Filter on it accordingly.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Any

from pm_pipeline.http import HttpClient

log = logging.getLogger(__name__)

MARKETS_PATH = "/markets/keyset"
MAX_PAGE_SIZE = 100

# Data minimization: fields that identify accounts or wallets. The analysis never
# needs them, so they are removed (at any depth) before anything is written.
# Found by profiling the live API on 2026-11-30.
DROP_KEYS = frozenset({"submitted_by", "createdBy", "marketMakerAddress", "resolvedBy"})


def scrub(value: Any) -> Any:
    """Return a copy of a JSON value with DROP_KEYS removed at every level."""
    if isinstance(value, dict):
        return {k: scrub(v) for k, v in value.items() if k not in DROP_KEYS}
    if isinstance(value, list):
        return [scrub(v) for v in value]
    return value


@dataclass
class PageStats:
    """Counters the CLI reports after each run (pages, records, cursors)."""

    pages: int = 0
    records: int = 0
    cursors_seen: set[str] = field(default_factory=set)


def iter_markets(
    client: HttpClient,
    *,
    closed: bool = False,
    page_size: int = MAX_PAGE_SIZE,
    max_pages: int | None = None,
    filters: dict[str, Any] | None = None,
    stats: PageStats | None = None,
) -> Iterator[dict[str, Any]]:
    """Yield raw market dicts from Gamma, following keyset pagination."""
    if not 1 <= page_size <= MAX_PAGE_SIZE:
        raise ValueError(f"page_size must be between 1 and {MAX_PAGE_SIZE}")
    stats = stats if stats is not None else PageStats()
    params: dict[str, Any] = {"limit": page_size, "closed": str(closed).lower(), **(filters or {})}
    cursor: str | None = None

    while True:
        page_params = params if cursor is None else {**params, "after_cursor": cursor}
        body = client.get_json(MARKETS_PATH, params=page_params)
        if not isinstance(body, dict):
            # Fail loudly on a schema change instead of landing garbage.
            raise TypeError(
                f"Expected a JSON object from {MARKETS_PATH}, got {type(body).__name__}"
            )
        markets = body.get("markets") or []
        stats.pages += 1
        stats.records += len(markets)
        yield from (scrub(market) for market in markets)

        cursor = body.get("next_cursor")
        if not cursor or not markets:
            return
        if cursor in stats.cursors_seen:  # defensive: never loop forever on a stuck cursor
            raise RuntimeError(f"Pagination cursor repeated: {cursor!r}")
        stats.cursors_seen.add(cursor)
        if max_pages is not None and stats.pages >= max_pages:
            log.info("Stopping after max_pages=%d", max_pages)
            return

"""Polymarket CLOB API: price history for outcome tokens.

Docs: https://docs.polymarket.com (CLOB API, `POST /batch-prices-history`).
- Public and read-only: no API key, no account.
- Up to 20 outcome tokens per request. The answer maps each token to its points,
  `{"t": unix seconds, "p": price}`.
- `fidelity` is the spacing of the points in minutes. Resolved markets only come
  back at 12 hours (720) or coarser; finer settings return nothing for them
  (reported by API users, matches what we need for day-ahead forecasts).
- Rate limits (docs, checked 2026-12-08): `/prices-history` 1,000 requests / 10s;
  the batch route isn't listed. The CLOB client is paced at 10 requests/s at most
  (CLOB_MIN_INTERVAL_S), a tenth of that.
- Requests take ~0.5 s each, so one at a time leaves the pace unused: a year of
  resolved markets is ~40,000 requests, over 7 hours in a row. `workers` runs a
  few at once (the client's pacing still spaces their starts), which cuts that
  to a bit over an hour. Records still come out in the order they were asked for.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any

from pm_pipeline.http import HttpClient

log = logging.getLogger(__name__)

BATCH_PRICES_PATH = "/batch-prices-history"
MAX_TOKENS_PER_REQUEST = 20  # documented cap (checked 2026-12-08)
DEFAULT_FIDELITY_MINUTES = 720


@dataclass
class HistoryStats:
    tokens: int = 0
    with_points: int = 0
    points: int = 0


def iter_price_histories(
    client: HttpClient,
    markets: Sequence[tuple[str, str]],
    *,
    fidelity_minutes: int = DEFAULT_FIDELITY_MINUTES,
    stats: HistoryStats | None = None,
    workers: int = 1,
) -> Iterator[dict[str, Any]]:
    """Yield one record per (market_id, token_id): the token's whole price history.

    A token with no history still yields a record (with an empty list), so it is
    stored as tried and not asked for again every day. With `workers` > 1, that
    many requests run at once; records still come out in input order.
    """
    if workers < 1:
        raise ValueError("workers must be at least 1")
    stats = stats if stats is not None else HistoryStats()
    batches = [
        markets[start : start + MAX_TOKENS_PER_REQUEST]
        for start in range(0, len(markets), MAX_TOKENS_PER_REQUEST)
    ]

    def fetch(batch: Sequence[tuple[str, str]]) -> dict[str, Any]:
        tokens = [token_id for _, token_id in batch]
        body = client.post_json(
            BATCH_PRICES_PATH,
            {"markets": tokens, "interval": "max", "fidelity": fidelity_minutes},
        )
        history = body.get("history") if isinstance(body, dict) else None
        if not isinstance(history, dict):
            # Fail loudly on a schema change instead of landing garbage.
            raise TypeError(f"Expected {{'history': {{...}}}} from {BATCH_PRICES_PATH}")
        unexpected = set(history) - set(tokens)
        if unexpected:
            raise RuntimeError(
                f"Got price history for {len(unexpected)} token(s) that weren't requested"
            )
        return history

    def records(
        batch: Sequence[tuple[str, str]], history: dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        for market_id, token_id in batch:
            points = [
                {"t": int(point["t"]), "p": float(point["p"])}
                for point in history.get(token_id) or []
                if isinstance(point, dict) and "t" in point and "p" in point
            ]
            stats.tokens += 1
            stats.points += len(points)
            stats.with_points += bool(points)
            yield {
                "market_id": market_id,
                "token_id": token_id,
                "fidelity_minutes": fidelity_minutes,
                "history": points,
            }

    if workers == 1:
        for batch in batches:
            yield from records(batch, fetch(batch))
        return
    # pool.map hands results back in submission order. If anything fails or the
    # caller stops early, requests that haven't started are cancelled.
    pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="clob-history")
    try:
        for batch, history in zip(batches, pool.map(fetch, batches), strict=True):
            yield from records(batch, history)
    finally:
        pool.shutdown(wait=True, cancel_futures=True)

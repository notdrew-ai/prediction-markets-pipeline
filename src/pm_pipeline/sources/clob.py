"""Polymarket CLOB API: price history for outcome tokens.

Docs: https://docs.polymarket.com (CLOB API, `POST /batch-prices-history`).
- Public and read-only: no API key, no account.
- Up to 20 outcome tokens per request. The answer maps each token to its points,
  `{"t": unix seconds, "p": price}`.
- `fidelity` is the spacing of the points in minutes. Resolved markets only come
  back at 12 hours (720) or coarser; finer settings return nothing for them
  (reported by API users, matches what we need for day-ahead forecasts).
- Rate limits (docs, checked 2026-12-08): `/prices-history` 1,000 requests / 10s;
  the batch route isn't listed. The shared client's pacing (4 requests/s) stays
  far below either.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator, Sequence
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
) -> Iterator[dict[str, Any]]:
    """Yield one record per (market_id, token_id): the token's whole price history.

    A token with no history still yields a record (with an empty list), so it is
    stored as tried and not asked for again every day.
    """
    stats = stats if stats is not None else HistoryStats()
    for start in range(0, len(markets), MAX_TOKENS_PER_REQUEST):
        chunk = markets[start : start + MAX_TOKENS_PER_REQUEST]
        tokens = [token_id for _, token_id in chunk]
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
        for market_id, token_id in chunk:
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

"""Polymarket Data API v2: price history for outcome tokens.

Why this exists: the CLOB's `POST /batch-prices-history`, which this pipeline used
first (ADR 0006), has answered `410 Gone` since 2026-12-11. Price history now comes
from the Data API (ADR 0009).

Docs (checked 2026-12-17): `GET https://data-api.polymarket.com/v2/prices-history`
- Public and read-only: no API key, no account. One token per request (`token_id`).
- `interval=max` asks for the whole history; `bucket_seconds=43200` asks for
  12-hour buckets, the spacing the CLOB used for resolved markets.
- Answer: `{"data": [{"timestamp", "price", "resolution_seconds"}, ...],
  "pagination": {"has_more", "next_cursor", ...}}`. The next page is
  `cursor=<next_cursor>`; up to 10,000 points a page, so one page is a few years
  of 12-hour points.
- A bucket point's `resolution_seconds` is the bucket width. Exact ticks carry 0:
  the latest observation, and for a resolved market a settlement point at its
  final value. Only bucket points are kept: they mean what the CLOB's 12-hour
  points meant, and a settlement point would hand a forecast the answer.
- A token the API doesn't know gets `404 not_found`: kept as an empty history,
  like a token with no trades. `429` comes with `Retry-After`, which the shared
  HttpClient honours.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import httpx

from pm_pipeline.http import HttpClient

log = logging.getLogger(__name__)

PRICES_HISTORY_PATH = "/v2/prices-history"
BUCKET_SECONDS = 43_200  # 12 hours
FIDELITY_MINUTES = BUCKET_SECONDS // 60  # kept in each record, as with the CLOB (720)
MAX_PAGES_PER_TOKEN = 20  # 10,000 points a page; anything near this is a bug, not data


@dataclass
class HistoryStats:
    tokens: int = 0
    with_points: int = 0
    points: int = 0
    exact_points_dropped: int = 0  # terminal and settlement ticks (resolution_seconds 0)
    other_widths_dropped: int = 0  # buckets we didn't ask for; should stay 0
    not_found: int = 0


def epoch_seconds(value: Any) -> int:
    """A point's timestamp as Unix seconds (accepts seconds, milliseconds or ISO 8601)."""
    if isinstance(value, bool):
        raise TypeError("timestamp is a boolean")
    if isinstance(value, int | float):
        number = float(value)
    elif isinstance(value, str):
        try:
            number = float(value)
        except ValueError:
            return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp())
    else:
        raise TypeError(f"Unexpected timestamp type: {type(value).__name__}")
    return int(number // 1000) if number > 1e11 else int(number)  # > 1e11: milliseconds


def fetch_token_history(
    client: HttpClient, token_id: str, stats: HistoryStats | None = None
) -> list[dict[str, Any]]:
    """The token's 12-hour price points as `[{"t": unix seconds, "p": price}]`, oldest first."""
    stats = stats if stats is not None else HistoryStats()
    params: dict[str, Any] = {
        "token_id": token_id,
        "interval": "max",
        "bucket_seconds": BUCKET_SECONDS,
    }
    points: dict[int, float] = {}
    for _page in range(MAX_PAGES_PER_TOKEN):
        try:
            body = client.get_json(PRICES_HISTORY_PATH, params)
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 404:
                stats.not_found += 1
                return []
            raise
        data = body.get("data") if isinstance(body, dict) else None
        if not isinstance(data, list):
            # Fail loudly on a schema change instead of landing garbage.
            raise TypeError(f"Expected {{'data': [...]}} from {PRICES_HISTORY_PATH}")
        for point in data:
            if not isinstance(point, dict) or "timestamp" not in point or "price" not in point:
                continue
            width = point.get("resolution_seconds")
            if width in (0, "0"):
                stats.exact_points_dropped += 1
                continue
            if width is not None and int(width) != BUCKET_SECONDS:
                stats.other_widths_dropped += 1
                continue
            points[epoch_seconds(point["timestamp"])] = float(point["price"])
        page = body.get("pagination") if isinstance(body.get("pagination"), dict) else {}
        cursor = page.get("next_cursor")
        if not page.get("has_more") or not cursor:
            break
        params = {**params, "cursor": cursor}
    else:
        raise RuntimeError(
            f"More than {MAX_PAGES_PER_TOKEN} pages of price history for token {token_id}"
        )
    return [{"t": t, "p": p} for t, p in sorted(points.items())]


def iter_price_histories(
    client: HttpClient,
    markets: Sequence[tuple[str, str]],
    *,
    stats: HistoryStats | None = None,
    workers: int = 1,
) -> Iterator[dict[str, Any]]:
    """Yield one record per (market_id, token_id): the token's whole price history.

    Same record shape as the CLOB version (ADR 0006), so loading and dbt don't change.
    A token with no history still yields a record (with an empty list), so it is
    stored as tried. With `workers` > 1, that many requests run at once; records
    still come out in input order.
    """
    if workers < 1:
        raise ValueError("workers must be at least 1")
    stats = stats if stats is not None else HistoryStats()

    def fetch(market: tuple[str, str]) -> tuple[list[dict[str, Any]], HistoryStats]:
        # Each request counts into its own HistoryStats; the caller's thread adds them
        # up, so worker threads never write to shared counters.
        local = HistoryStats()
        return fetch_token_history(client, market[1], local), local

    def record(
        market: tuple[str, str], history: list[dict[str, Any]], local: HistoryStats
    ) -> dict[str, Any]:
        stats.tokens += 1
        stats.points += len(history)
        stats.with_points += bool(history)
        stats.exact_points_dropped += local.exact_points_dropped
        stats.other_widths_dropped += local.other_widths_dropped
        stats.not_found += local.not_found
        return {
            "market_id": market[0],
            "token_id": market[1],
            "fidelity_minutes": FIDELITY_MINUTES,
            "history": history,
            "api": "data-api/v2/prices-history",
        }

    if workers == 1:
        for market in markets:
            yield record(market, *fetch(market))
        return
    # pool.map hands results back in submission order. If anything fails or the
    # caller stops early, requests that haven't started are cancelled.
    pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="price-history")
    try:
        for market, (history, local) in zip(markets, pool.map(fetch, markets), strict=True):
            yield record(market, history, local)
    finally:
        pool.shutdown(wait=True, cancel_futures=True)

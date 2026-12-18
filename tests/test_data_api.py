"""Data API v2 price history: one token per request, bucket points only, pages,
unknown tokens, schema guards, ordered results with workers. No network."""

from __future__ import annotations

import threading
import time

import httpx
import pytest

from pm_pipeline.http import HttpClient
from pm_pipeline.sources.data_api import (
    BUCKET_SECONDS,
    HistoryStats,
    epoch_seconds,
    fetch_token_history,
    iter_price_histories,
)


def client_for(handler) -> HttpClient:
    return HttpClient(
        "https://data-api.example.test",
        transport=httpx.MockTransport(handler),
        min_interval_s=0,
        sleep=lambda _: None,
    )


def bucket(t: int, p: float) -> dict:
    return {"timestamp": t, "price": p, "resolution_seconds": BUCKET_SECONDS}


def page(points: list[dict], next_cursor: str | None = None) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "data": points,
            "pagination": {"has_more": next_cursor is not None, "next_cursor": next_cursor},
        },
    )


def test_one_request_per_token_asks_for_12_hour_buckets_of_the_whole_history():
    seen: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        assert request.url.path == "/v2/prices-history"
        seen.append(dict(request.url.params))
        return page([bucket(1_764_000_000, 0.61)])

    records = list(iter_price_histories(client_for(handler), [("12", "111"), ("34", "222")]))

    assert [params["token_id"] for params in seen] == ["111", "222"]
    assert {params["interval"] for params in seen} == {"max"}
    assert {params["bucket_seconds"] for params in seen} == {str(BUCKET_SECONDS)}
    assert records[0] == {
        "market_id": "12",
        "token_id": "111",
        "fidelity_minutes": 720,
        "history": [{"t": 1_764_000_000, "p": 0.61}],
        "api": "data-api/v2/prices-history",
    }


def test_exact_ticks_are_dropped_so_the_settlement_price_never_becomes_a_forecast():
    def handler(request: httpx.Request) -> httpx.Response:
        return page(
            [
                bucket(1_764_000_000, 0.40),
                bucket(1_764_043_200, 0.45),
                {"timestamp": 1_764_050_000, "price": 0.47, "resolution_seconds": 0},  # latest
                {"timestamp": 1_764_086_400, "price": 1.0, "resolution_seconds": 0},  # settled
                {"timestamp": 1_764_000_000, "price": 0.42, "resolution_seconds": 1800},
            ]
        )

    stats = HistoryStats()
    history = fetch_token_history(client_for(handler), "111", stats)

    assert history == [{"t": 1_764_000_000, "p": 0.40}, {"t": 1_764_043_200, "p": 0.45}]
    assert (stats.exact_points_dropped, stats.other_widths_dropped) == (2, 1)


def test_follows_the_cursor_until_there_are_no_more_pages():
    cursors: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        cursors.append(request.url.params.get("cursor"))
        if "cursor" not in request.url.params:
            return page([bucket(1_764_043_200, 0.5)], next_cursor="c2")
        return page([bucket(1_764_000_000, 0.4)])

    history = fetch_token_history(client_for(handler), "111")

    assert cursors == [None, "c2"]
    assert [point["t"] for point in history] == [1_764_000_000, 1_764_043_200]  # oldest first


def test_endless_pages_fail_loudly():
    def handler(request: httpx.Request) -> httpx.Response:
        return page([bucket(1_764_000_000, 0.4)], next_cursor="again")

    with pytest.raises(RuntimeError, match="pages of price history"):
        fetch_token_history(client_for(handler), "111")


def test_an_unknown_token_is_recorded_with_an_empty_history():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.params["token_id"] == "404":  # noqa: S105 - a token id, not a secret
            return httpx.Response(404, json={"error": "token not found", "code": "not_found"})
        return page([bucket(1_764_000_000, 0.5)])

    stats = HistoryStats()
    records = list(
        iter_price_histories(client_for(handler), [("1", "404"), ("2", "222")], stats=stats)
    )

    assert [record["history"] for record in records] == [[], [{"t": 1_764_000_000, "p": 0.5}]]
    assert (stats.tokens, stats.with_points, stats.points, stats.not_found) == (2, 1, 1, 1)


def test_a_bad_request_still_fails_the_run():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(400, json={"error": "bad bucket", "code": "invalid_parameter"})

    with pytest.raises(httpx.HTTPStatusError):
        fetch_token_history(client_for(handler), "111")


def test_a_changed_answer_shape_fails_loudly():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"history": [{"t": 1, "p": 0.5}]})

    with pytest.raises(TypeError, match="Expected"):
        fetch_token_history(client_for(handler), "111")


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (1_764_000_000, 1_764_000_000),
        (1_764_000_000_000, 1_764_000_000),  # milliseconds
        ("1764000000", 1_764_000_000),
        ("2025-11-24T16:00:00Z", 1_764_000_000),
    ],
)
def test_timestamps_become_unix_seconds(value, expected):
    assert epoch_seconds(value) == expected


def test_workers_overlap_requests_but_keep_input_order_and_shared_counts():
    in_flight = 0
    peak = 0
    lock = threading.Lock()

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal in_flight, peak
        with lock:
            in_flight += 1
            peak = max(peak, in_flight)
        time.sleep(0.02)
        with lock:
            in_flight -= 1
        token = request.url.params["token_id"]
        return page([bucket(1_764_000_000, int(token) / 1000)])

    markets = [(str(i), str(100 + i)) for i in range(12)]
    stats = HistoryStats()
    records = list(iter_price_histories(client_for(handler), markets, stats=stats, workers=4))

    assert [record["market_id"] for record in records] == [str(i) for i in range(12)]
    assert peak > 1
    assert (stats.tokens, stats.points, stats.with_points) == (12, 12, 12)


def test_workers_must_be_positive():
    with pytest.raises(ValueError, match="workers"):
        list(iter_price_histories(client_for(lambda r: page([])), [("1", "2")], workers=0))

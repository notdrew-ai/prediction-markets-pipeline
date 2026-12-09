"""CLOB price history: batching, empty histories, schema guards. No network."""

from __future__ import annotations

import json
import threading
import time

import httpx
import pytest

from pm_pipeline.http import HttpClient
from pm_pipeline.sources.clob import HistoryStats, iter_price_histories


def client_for(handler) -> HttpClient:
    return HttpClient(
        "https://clob.example.test",
        transport=httpx.MockTransport(handler),
        min_interval_s=0,
        sleep=lambda _: None,
    )


def test_asks_for_20_tokens_at_a_time_at_12_hour_fidelity():
    bodies: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.read())
        bodies.append(body)
        history = {token: [{"t": 1_700_000_000, "p": 0.42}] for token in body["markets"]}
        return httpx.Response(200, json={"history": history})

    markets = [(str(i), f"9{i:05d}") for i in range(45)]
    records = list(iter_price_histories(client_for(handler), markets))

    assert [len(body["markets"]) for body in bodies] == [20, 20, 5]
    assert {body["fidelity"] for body in bodies} == {720}
    assert {body["interval"] for body in bodies} == {"max"}
    assert [r["market_id"] for r in records] == [str(i) for i in range(45)]
    assert records[0]["history"] == [{"t": 1_700_000_000, "p": 0.42}]


def test_a_token_without_history_is_still_recorded():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"history": {"111": [{"t": 1, "p": 0.5}]}})

    stats = HistoryStats()
    records = list(
        iter_price_histories(client_for(handler), [("1", "111"), ("2", "222")], stats=stats)
    )

    assert [r["history"] for r in records] == [[{"t": 1, "p": 0.5}], []]
    assert (stats.tokens, stats.with_points, stats.points) == (2, 1, 1)


def test_history_for_a_token_not_asked_for_fails_loudly():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"history": {"999": []}})

    with pytest.raises(RuntimeError, match="weren't requested"):
        list(iter_price_histories(client_for(handler), [("1", "111")]))


def test_an_unexpected_answer_shape_fails_loudly():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[{"t": 1, "p": 0.5}])

    with pytest.raises(TypeError, match="Expected"):
        list(iter_price_histories(client_for(handler), [("1", "111")]))


# --- Several requests at once --------------------------------------------------


def echo_handler(delays_s: dict[str, float] | None = None):
    """Answers each token with one point priced from its id; optional per-batch delays
    (keyed by the batch's first token) make later batches finish first."""
    in_flight = 0
    peak = 0
    lock = threading.Lock()

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal in_flight, peak
        tokens = json.loads(request.read())["markets"]
        with lock:
            in_flight += 1
            peak = max(peak, in_flight)
        time.sleep((delays_s or {}).get(tokens[0], 0.0))
        with lock:
            in_flight -= 1
        history = {token: [{"t": int(token), "p": 0.5}] for token in tokens}
        return httpx.Response(200, json={"history": history})

    handler.peak = lambda: peak
    return handler


def test_workers_keep_records_in_the_order_asked_for():
    markets = [(str(i), str(1000 + i)) for i in range(100)]  # 5 batches
    # The first batch answers last, so out-of-order completion would show.
    handler = echo_handler(delays_s={"1000": 0.2})
    stats = HistoryStats()

    records = list(iter_price_histories(client_for(handler), markets, stats=stats, workers=4))

    assert [r["market_id"] for r in records] == [str(i) for i in range(100)]
    assert [r["history"][0]["t"] for r in records] == [1000 + i for i in range(100)]
    assert (stats.tokens, stats.with_points, stats.points) == (100, 100, 100)
    assert handler.peak() > 1  # requests really did overlap


def test_a_failure_in_any_worker_still_fails_the_fetch():
    def handler(request: httpx.Request) -> httpx.Response:
        tokens = json.loads(request.read())["markets"]
        if tokens[0] == "1040":  # the third batch
            return httpx.Response(200, json={"history": {"999": []}})
        return httpx.Response(200, json={"history": {t: [] for t in tokens}})

    markets = [(str(i), str(1000 + i)) for i in range(100)]
    with pytest.raises(RuntimeError, match="weren't requested"):
        list(iter_price_histories(client_for(handler), markets, workers=3))


def test_workers_must_be_positive():
    with pytest.raises(ValueError, match="workers"):
        list(iter_price_histories(client_for(echo_handler()), [("1", "1001")], workers=0))

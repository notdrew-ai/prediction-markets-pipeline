"""CLOB price history: batching, empty histories, schema guards. No network."""

from __future__ import annotations

import json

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

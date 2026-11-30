"""Keyset pagination tests for the Polymarket source. Payloads are minimal fakes."""

from __future__ import annotations

import httpx
import pytest

from pm_pipeline.http import HttpClient
from pm_pipeline.sources.polymarket import PageStats, iter_markets


def client_for(handler) -> HttpClient:
    return HttpClient(
        "https://gamma.example.test",
        transport=httpx.MockTransport(handler),
        min_interval_s=0,
        sleep=lambda _: None,
    )


def test_follows_cursor_until_last_page():
    seen_params = []

    def handler(request: httpx.Request) -> httpx.Response:
        params = dict(request.url.params)
        seen_params.append(params)
        if "after_cursor" not in params:
            return httpx.Response(
                200, json={"markets": [{"id": "1"}, {"id": "2"}], "next_cursor": "c1"}
            )
        return httpx.Response(200, json={"markets": [{"id": "3"}]})  # no cursor = last page

    stats = PageStats()
    ids = [m["id"] for m in iter_markets(client_for(handler), page_size=2, stats=stats)]

    assert ids == ["1", "2", "3"]
    assert stats.pages == 2
    assert stats.records == 3
    assert seen_params[0] == {"limit": "2", "closed": "false"}
    assert seen_params[1]["after_cursor"] == "c1"


def test_passes_filters_and_closed_flag():
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen.update(request.url.params)
        return httpx.Response(200, json={"markets": []})

    list(iter_markets(client_for(handler), closed=True, filters={"end_date_min": "2026-11-23"}))
    assert seen["closed"] == "true"
    assert seen["end_date_min"] == "2026-11-23"


def test_max_pages_stops_early():
    counter = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        counter["n"] += 1
        return httpx.Response(
            200, json={"markets": [{"id": str(counter["n"])}], "next_cursor": f"c{counter['n']}"}
        )

    markets = list(iter_markets(client_for(handler), page_size=1, max_pages=2))
    assert len(markets) == 2
    assert counter["n"] == 2


def test_repeated_cursor_raises():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"markets": [{"id": "x"}], "next_cursor": "stuck"})

    with pytest.raises(RuntimeError, match="repeated"):
        list(iter_markets(client_for(handler), page_size=1))


def test_unexpected_shape_fails_loudly():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[{"id": "1"}])  # a list, not {"markets": [...]}

    with pytest.raises(TypeError):
        list(iter_markets(client_for(handler)))


def test_identifier_fields_are_dropped_at_every_level():
    def handler(request: httpx.Request) -> httpx.Response:
        market = {
            "id": "1",
            "submitted_by": "0xabc",
            "marketMakerAddress": "0xdef",
            "events": [{"id": "e1", "createdBy": "42", "title": "kept"}],
        }
        return httpx.Response(200, json={"markets": [market]})

    [market] = list(iter_markets(client_for(handler)))
    assert market == {"id": "1", "events": [{"id": "e1", "title": "kept"}]}


@pytest.mark.parametrize("size", [0, 101])
def test_rejects_bad_page_size(size):
    with pytest.raises(ValueError, match="page_size"):
        list(iter_markets(client_for(lambda r: httpx.Response(200, json={})), page_size=size))

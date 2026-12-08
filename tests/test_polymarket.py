"""Keyset pagination tests for the Polymarket source. Payloads are minimal fakes."""

from __future__ import annotations

import httpx
import pytest

from pm_pipeline.http import HttpClient
from pm_pipeline.sources.polymarket import (
    PageStats,
    is_settled,
    iter_markets,
    iter_markets_by_id,
)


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


def by_id_handler(requests: list[httpx.Request], drop: frozenset[str] = frozenset()):
    """Answers like Gamma: returns the requested ids (minus `drop`) as markets."""

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        ids = request.url.params.get_list("id")
        return httpx.Response(200, json={"markets": [{"id": i} for i in ids if i not in drop]})

    return handler


def test_by_id_asks_for_open_and_closed_markets_100_ids_at_a_time():
    requests: list[httpx.Request] = []
    ids = list(range(1, 251))

    markets = list(iter_markets_by_id(client_for(by_id_handler(requests)), ids))

    assert [int(m["id"]) for m in markets] == ids
    assert [len(r.url.params.get_list("id")) for r in requests] == [100, 100, 50]
    # Without closed=any the API would default to open markets only.
    assert {r.url.params["closed"] for r in requests} == {"any"}


def test_by_id_reports_ids_the_api_did_not_return():
    requests: list[httpx.Request] = []
    missing: list[int] = []
    handler = by_id_handler(requests, drop=frozenset({"2"}))

    markets = list(iter_markets_by_id(client_for(handler), [1, 2, 3], missing=missing))

    assert [m["id"] for m in markets] == ["1", "3"]
    assert missing == [2]


def test_by_id_fails_loudly_if_the_filter_is_ignored():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"markets": [{"id": "999"}]})

    with pytest.raises(RuntimeError, match="not requested"):
        list(iter_markets_by_id(client_for(handler), [1, 2]))


@pytest.mark.parametrize(
    ("market", "expected"),
    [
        ({"closed": True, "umaResolutionStatus": "resolved"}, True),
        ({"closed": True, "outcomePrices": '["1", "0"]'}, True),
        ({"closed": True, "outcomePrices": '["0", "1"]', "umaResolutionStatus": None}, True),
        ({"closed": True, "outcomePrices": '["0.97", "0.03"]'}, False),  # closed, not settled
        ({"closed": True, "outcomePrices": '["0.5", "0.5"]'}, False),
        ({"closed": True, "umaResolutionStatus": "proposed"}, False),
        ({"closed": True, "outcomePrices": "[]"}, False),
        ({"closed": True, "outcomePrices": "not json"}, False),
        ({"closed": False, "outcomePrices": '["1", "0"]'}, False),  # still trading
        ({"closed": "true", "umaResolutionStatus": "resolved"}, False),  # wrong type
    ],
)
def test_is_settled(market, expected):
    assert is_settled(market) is expected


def test_by_id_stops_once_every_id_is_back():
    # Like Gamma: a full page carries a next cursor even when nothing is left.
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if "after_cursor" in request.url.params:
            return httpx.Response(200, json={"markets": []})
        ids = request.url.params.get_list("id")
        body = {"markets": [{"id": i} for i in ids]}
        if len(ids) == 100:
            body["next_cursor"] = f"cursor-after-{ids[-1]}"
        return httpx.Response(200, json=body)

    markets = list(iter_markets_by_id(client_for(handler), list(range(1, 251))))

    assert len(markets) == 250
    assert len(requests) == 3  # was 5: two full chunks each paid for an empty page
    assert not any("after_cursor" in r.url.params for r in requests)

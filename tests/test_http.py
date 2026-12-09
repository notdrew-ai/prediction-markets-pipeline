"""Retry/backoff policy tests. No network: httpx.MockTransport plays the server."""

from __future__ import annotations

import threading

import httpx
import pytest

from pm_pipeline.http import HttpClient, RetryError, backoff_delay, retry_after_seconds


def make_client(handler, **kwargs) -> tuple[HttpClient, list[float]]:
    sleeps: list[float] = []
    client = HttpClient(
        "https://api.example.test",
        transport=httpx.MockTransport(handler),
        min_interval_s=0,
        sleep=sleeps.append,
        **kwargs,
    )
    return client, sleeps


def responses(*items):
    """Handler that returns the given responses (or raises given exceptions) in order."""
    queue = list(items)

    def handler(request: httpx.Request) -> httpx.Response:
        item = queue.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    return handler


def test_retries_429_then_succeeds():
    client, sleeps = make_client(
        responses(httpx.Response(429), httpx.Response(429), httpx.Response(200, json={"ok": True}))
    )
    assert client.get_json("/x") == {"ok": True}
    assert client.request_count == 3
    assert client.retry_count == 2
    assert len(sleeps) == 2


def test_honours_numeric_retry_after():
    client, sleeps = make_client(
        responses(httpx.Response(429, headers={"Retry-After": "7"}), httpx.Response(200, json=[]))
    )
    client.get_json("/x")
    assert sleeps == [7.0]


def test_retries_transport_errors():
    client, _ = make_client(
        responses(httpx.ConnectError("boom"), httpx.Response(200, json={"ok": True}))
    )
    assert client.get_json("/x") == {"ok": True}


def test_does_not_retry_client_errors():
    client, sleeps = make_client(responses(httpx.Response(404)))
    with pytest.raises(httpx.HTTPStatusError):
        client.get_json("/missing")
    assert client.request_count == 1
    assert sleeps == []


def test_gives_up_after_max_attempts():
    client, sleeps = make_client(
        responses(*[httpx.Response(503)] * 3),
        max_attempts=3,
    )
    with pytest.raises(RetryError, match="after 3 attempts"):
        client.get_json("/x")
    assert client.request_count == 3
    assert len(sleeps) == 2  # no pointless sleep after the final attempt


def test_paces_requests():
    # A clock that never moves: every request after the first must wait the full gap.
    client = HttpClient(
        "https://api.example.test",
        transport=httpx.MockTransport(lambda r: httpx.Response(200, json={})),
        min_interval_s=1.0,
        sleep=(sleeps := []).append,
        clock=lambda: 0.0,
    )
    client.get_json("/a")
    client.get_json("/b")
    assert sleeps == [1.0]


def test_callers_arriving_together_get_evenly_spaced_slots():
    # Three requests that arrive at the same moment (the clock doesn't move): each
    # reserves the next free slot, so they start 1s apart instead of all at once.
    client = HttpClient(
        "https://api.example.test",
        transport=httpx.MockTransport(lambda r: httpx.Response(200, json={})),
        min_interval_s=1.0,
        sleep=(sleeps := []).append,
        clock=lambda: 0.0,
    )
    for path in ("/a", "/b", "/c"):
        client.get_json(path)
    assert sleeps == [1.0, 2.0]


def test_counts_every_request_when_shared_between_threads():
    client, _ = make_client(lambda r: httpx.Response(200, json={}))

    def work():
        for _ in range(25):
            client.get_json("/x")

    threads = [threading.Thread(target=work) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert (client.request_count, client.retry_count) == (200, 0)


@pytest.mark.parametrize("attempt", range(1, 12))
def test_backoff_delay_stays_within_bounds(attempt):
    delay = backoff_delay(attempt, base_s=1.0, cap_s=60.0)
    assert 0 <= delay <= min(60.0, 2 ** (attempt - 1))


@pytest.mark.parametrize(
    ("header", "expected"),
    [
        ("5", 5.0),
        ("0", 0.0),
        ("9999", 120.0),
        ("Wed, 21 Oct 2026 07:28:00 GMT", None),
        (None, None),
    ],
)
def test_retry_after_parsing(header, expected):
    headers = {"Retry-After": header} if header is not None else {}
    assert retry_after_seconds(httpx.Response(429, headers=headers)) == expected


def test_post_json_sends_the_body_and_retries_like_get():
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if len(seen) == 1:
            return httpx.Response(503)
        return httpx.Response(200, json={"ok": True})

    client, _ = make_client(handler)
    assert client.post_json("/batch", {"markets": ["1", "2"]}) == {"ok": True}
    assert [r.method for r in seen] == ["POST", "POST"]
    assert seen[0].read() == b'{"markets":["1","2"]}'
    assert client.retry_count == 1

"""A small HTTP client with retries, exponential backoff and request pacing.

Public APIs fail in boring ways: rate limits (429), brief server errors (5xx),
dropped connections. A daily job has to ride those out on its own, without
hammering the API while it does.

Policy
- Retry on 429, 5xx and transport errors (timeouts, resets).
- Never retry other 4xx: a 400/404/422 means *our* request is wrong, and
  sending it again won't fix it. Fail fast so the bug gets noticed.
- Wait = the server's numeric `Retry-After` if it sends one, otherwise
  exponential backoff with "full jitter": random(0, base * 2^(attempt-1)),
  capped. Jitter spreads retries out so clients don't retry in lockstep.
- Pace every request (a minimum gap between calls) so we stay well under
  the API's published limits instead of discovering them the hard way.
- Safe to share between threads: each request reserves its start slot under a
  lock, so concurrent requests are spaced exactly like sequential ones.

`sleep` and `clock` are injectable so tests run instantly with no network.
"""

from __future__ import annotations

import logging
import random
import threading
import time
from collections.abc import Callable, Mapping
from typing import Any

import httpx

log = logging.getLogger(__name__)

RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})
MAX_RETRY_AFTER_S = 120.0  # never let one header stall the job for long


class RetryError(RuntimeError):
    """Raised when a request still fails after the last attempt."""


def backoff_delay(attempt: int, base_s: float = 1.0, cap_s: float = 60.0) -> float:
    """Full-jitter exponential backoff for a 1-based attempt number."""
    ceiling = min(cap_s, base_s * 2 ** (attempt - 1))
    return random.uniform(0, ceiling)  # noqa: S311 - jitter, not cryptography


def retry_after_seconds(response: httpx.Response) -> float | None:
    """Numeric `Retry-After` in seconds, or None if absent or not a number."""
    value = response.headers.get("Retry-After")
    if value is None:
        return None
    try:
        return min(max(0.0, float(value)), MAX_RETRY_AFTER_S)
    except ValueError:
        return None  # HTTP-date form: fall back to our own backoff


class HttpClient:
    """JSON client used by every source module: paced, with retries on transient errors.

    Reads only. POST is here because some read endpoints take their arguments in a
    JSON body (e.g. the CLOB's batch price history); retrying them is safe.
    """

    def __init__(
        self,
        base_url: str,
        *,
        timeout_s: float = 30.0,
        max_attempts: int = 5,
        min_interval_s: float = 0.25,
        user_agent: str = "prediction-markets-pipeline/0.1",
        transport: httpx.BaseTransport | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        self._client = httpx.Client(
            base_url=base_url,
            timeout=timeout_s,
            headers={"User-Agent": user_agent, "Accept": "application/json"},
            transport=transport,
        )
        self._max_attempts = max_attempts
        self._min_interval_s = min_interval_s
        self._sleep = sleep
        self._clock = clock
        self._last_request_at: float | None = None
        self._lock = threading.Lock()
        self.request_count = 0
        self.retry_count = 0

    def __enter__(self) -> HttpClient:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def close(self) -> None:
        self._client.close()

    def _pace(self) -> None:
        """Wait for this request's start slot: at least min_interval after the last one.

        The slot is reserved under the lock and the wait happens outside it, so
        threads queue up evenly instead of all firing after the same gap.
        """
        with self._lock:
            now = self._clock()
            start = now
            if self._last_request_at is not None:
                start = max(now, self._last_request_at + self._min_interval_s)
            self._last_request_at = start
            self.request_count += 1
        if start > now:
            self._sleep(start - now)

    def get_json(self, path: str, params: Mapping[str, Any] | None = None) -> Any:
        """GET `path` and return parsed JSON, retrying transient failures."""
        return self._request_json("GET", path, params=params)

    def post_json(self, path: str, body: Mapping[str, Any]) -> Any:
        """POST a JSON body to a read-only endpoint and return parsed JSON."""
        return self._request_json("POST", path, json=body)

    def _request_json(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        json: Mapping[str, Any] | None = None,
    ) -> Any:
        for attempt in range(1, self._max_attempts + 1):
            self._pace()
            try:
                response = self._client.request(method, path, params=params, json=json)
            except httpx.TransportError as exc:
                reason = f"{type(exc).__name__}: {exc}"
                delay = backoff_delay(attempt)
            else:
                if response.status_code < 400:
                    return response.json()
                if response.status_code not in RETRYABLE_STATUS:
                    response.raise_for_status()  # non-retryable 4xx: fail fast
                reason = f"HTTP {response.status_code}"
                server_wait = retry_after_seconds(response)
                delay = server_wait if server_wait is not None else backoff_delay(attempt)

            if attempt == self._max_attempts:
                raise RetryError(f"{method} {path} failed after {attempt} attempts ({reason})")
            with self._lock:
                self.retry_count += 1
            log.warning(
                "%s %s attempt %d/%d failed (%s); retrying in %.1fs",
                method,
                path,
                attempt,
                self._max_attempts,
                reason,
                delay,
            )
            self._sleep(delay)
        raise AssertionError("unreachable")  # pragma: no cover

"""HTTP for extractors: rate limit + retries on transient failures only (P02 deep dive §1).

Retried: network errors, 429 (rate limited) and 5xx (server trouble), with exponential backoff
and jitter so many clients don't retry in lock-step. Not retried: any other 4xx. A 404 for a
holiday is a fact ("no data that day"), not a glitch, so it fails at once.
"""

import time
from collections.abc import Callable

import httpx
from tenacity import Retrying, retry_if_exception_type, stop_after_attempt, wait_exponential_jitter
from tenacity.wait import wait_base


class RetryableStatus(httpx.HTTPStatusError):
    """A 429 or 5xx response: worth trying again after a pause."""


class TokenBucket:
    """Allows `rate` requests per second on average, with bursts of up to `rate` requests.

    Tokens refill continuously; `take()` sleeps until one is available. SEC EDGAR asks clients to
    stay at or below 10 requests per second.
    """

    def __init__(
        self,
        rate: float,
        clock: Callable[[], float] | None = None,
        sleep: Callable[[float], None] | None = None,
    ) -> None:
        self._rate = rate
        self._capacity = rate
        self._tokens = rate
        self._clock = clock or time.monotonic
        self._sleep = sleep or time.sleep
        self._updated = self._clock()

    def take(self) -> None:
        now = self._clock()
        self._tokens = min(self._capacity, self._tokens + (now - self._updated) * self._rate)
        self._updated = now
        if self._tokens < 1:
            wait = (1 - self._tokens) / self._rate  # time until one whole token has refilled
            self._sleep(wait)
            self._tokens = 1.0
            self._updated = self._clock()
        self._tokens -= 1


def fetch(
    client: httpx.Client,
    url: str,
    params: dict[str, str],
    bucket: TokenBucket,
    wait: wait_base | None = None,
    attempts: int = 5,
) -> bytes:
    """GET and return the raw bytes (never re-serialised, so the checksum is of what was sent)."""
    retrying = Retrying(
        stop=stop_after_attempt(attempts),
        wait=wait or wait_exponential_jitter(initial=1, max=60),
        retry=retry_if_exception_type((httpx.TransportError, RetryableStatus)),
        reraise=True,  # after the last attempt, raise the real error, not tenacity's wrapper
    )
    for attempt in retrying:
        with attempt:
            bucket.take()
            response = client.get(url, params=params, timeout=30)
            if response.status_code == 429 or response.status_code >= 500:
                raise RetryableStatus(
                    f"retryable {response.status_code} from {url}",
                    request=response.request,
                    response=response,
                )
            response.raise_for_status()  # any other 4xx: fail fast
            return response.content
    raise AssertionError("unreachable: tenacity either returns or re-raises")

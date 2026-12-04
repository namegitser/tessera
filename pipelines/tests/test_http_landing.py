"""Spec for extractor HTTP and landing (P02 step 3). Written first."""

import hashlib
from datetime import UTC, date, datetime

import httpx
import pytest
from tenacity import wait_none

from extractors.common.http import TokenBucket, fetch
from extractors.common.landing import checksum, ingest_id, land


class _Clock:
    """A fake clock: sleeping advances time instantly, and records how long we slept."""

    def __init__(self) -> None:
        self.now = 0.0
        self.slept = 0.0

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds
        self.slept += seconds


def _client(statuses: list[int], calls: list[int]) -> httpx.Client:
    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        status = statuses[min(len(calls), len(statuses)) - 1]
        return httpx.Response(status, content=b'{"ok": true}' if status == 200 else b"no")

    return httpx.Client(transport=httpx.MockTransport(handler))


def _bucket() -> TokenBucket:
    clock = _Clock()
    return TokenBucket(10, clock=clock, sleep=clock.sleep)


def test_two_503s_then_200_succeeds_after_three_attempts() -> None:
    calls: list[int] = []
    raw = fetch(
        _client([503, 503, 200], calls), "https://x.test/a", {}, _bucket(), wait=wait_none()
    )
    assert raw == b'{"ok": true}' and len(calls) == 3


def test_429_is_retried() -> None:
    calls: list[int] = []
    fetch(_client([429, 200], calls), "https://x.test/a", {}, _bucket(), wait=wait_none())
    assert len(calls) == 2


def test_a_404_fails_immediately() -> None:
    calls: list[int] = []
    with pytest.raises(httpx.HTTPStatusError):
        fetch(_client([404, 200], calls), "https://x.test/a", {}, _bucket(), wait=wait_none())
    assert len(calls) == 1  # "no data for this date" is a fact, not a transient error


def test_retries_are_bounded() -> None:
    calls: list[int] = []
    with pytest.raises(httpx.HTTPError):
        fetch(
            _client([500], calls), "https://x.test/a", {}, _bucket(), wait=wait_none(), attempts=4
        )
    assert len(calls) == 4


def test_token_bucket_spaces_requests() -> None:
    clock = _Clock()
    bucket = TokenBucket(10, clock=clock, sleep=clock.sleep)
    for _ in range(21):  # a burst of 10 is allowed, then 11 more at 10 per second
        bucket.take()
    assert clock.slept == pytest.approx(1.1, abs=0.01)


class _MemoryStore:
    def __init__(self) -> None:
        self.objects: dict[str, tuple[bytes, dict[str, str]]] = {}

    def put(self, key: str, data: bytes, metadata: dict[str, str]) -> None:
        self.objects[key] = (data, metadata)

    def get(self, key: str) -> tuple[bytes, dict[str, str]]:
        return self.objects[key]


def test_landing_is_verbatim_and_deterministic() -> None:
    raw = b'{"observations": [{"date": "2026-03-16", "value": "4.30"}]}'
    received = datetime(2026, 3, 17, 0, 30, tzinfo=UTC)
    store = _MemoryStore()

    landed = land(store, raw, "fred.sofr", date(2026, 3, 16), "observations.json", received)

    assert landed.checksum == hashlib.sha256(raw).hexdigest() == checksum(raw)
    assert landed.ingest_id == hashlib.sha256(f"fred.sofr|{landed.checksum}".encode()).hexdigest()
    assert landed.ingest_id == ingest_id("fred.sofr", landed.checksum)
    assert landed.key == "landing/fred.sofr/2026-03-16/observations.json"
    data, metadata = store.get(landed.key)
    assert data == raw  # the exact bytes, never re-serialised
    assert metadata["received-at"] == "2026-03-17T00:30:00+00:00"
    assert land(store, raw, "fred.sofr", date(2026, 3, 16), "observations.json", received) == landed

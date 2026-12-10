"""Inference log, routing, shadow/paired scoring and resilience (P09 steps 13, 14, 16)."""

import subprocess
import sys
import uuid
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient
from test_api import STOCK_B

from app import inference_log, runtime, shadow
from app.api.v1 import routes
from app.main import app
from app.resilience import CircuitBreaker
from app.routing import route
from app.state import STATE

client = TestClient(app)
IDS = [str(uuid.UUID(int=i)) for i in range(10_000)]


class FakeLogger:
    def __init__(self) -> None:
        self.records: list[dict[str, Any]] = []

    def log(self, record: dict[str, Any]) -> None:
        self.records.append(record)

    def flush(self, timeout_s: float = 10.0) -> int:
        return 0


@pytest.fixture
def logger(loaded: None) -> Iterator[FakeLogger]:
    STATE.logger = FakeLogger()
    yield STATE.logger
    STATE.logger = None


def test_routing_is_identical_across_processes_and_10_percent() -> None:
    """Python's hash() would differ per process (PYTHONHASHSEED); SHA-256 buckets do not."""
    here = [route(i, "exp-1") for i in IDS]
    code = (
        "import sys; from app.routing import route; "
        "print(''.join('c' if route(i, 'exp-1') == 'challenger' else 'p' for i in sys.argv[1:]))"
    )
    other = subprocess.run(  # noqa: S603 (our interpreter, our code, generated ids)
        [sys.executable, "-c", code, *IDS],
        capture_output=True,
        text=True,
        check=True,
        env={"PYTHONHASHSEED": "123", "PYTHONPATH": ":".join(sys.path)},
    )
    assert "".join("c" if r == "challenger" else "p" for r in here) == other.stdout.strip()
    assert abs(here.count("challenger") / len(IDS) - 0.10) <= 0.01


def test_shadow_queue_is_bounded() -> None:
    q = shadow.queue()
    while not q.empty():
        q.get_nowait()
    before = shadow.DROPPED._value.get()
    assert all(shadow.submit(lambda: None) for _ in range(shadow.MAX_QUEUE))
    assert shadow.submit(lambda: None) is False  # full: dropped and counted, never blocking
    assert shadow.DROPPED._value.get() == before + 1
    while not q.empty():
        q.get_nowait()


def test_circuit_breaker_opens_and_cools_down() -> None:
    b = CircuitBreaker(threshold=3, window_s=30, cooldown_s=30)
    for t in (1.0, 2.0, 3.0):
        b.failure("m", now=t)
    assert not b.allow("m", now=4.0) and b.allow("m", now=34.0)


def test_failing_champion_is_served_by_the_fallback(
    logger: FakeLogger, monkeypatch: pytest.MonkeyPatch
) -> None:
    champion = STATE.models["break-classifier"]
    assert champion.fallback is not None
    real = runtime.run

    def flaky(session: Any, x: Any, kind: str) -> Any:
        if session is champion.session:
            raise RuntimeError("onnx session failed")
        return real(session, x, kind)

    monkeypatch.setattr(runtime, "run", flaky)
    body = client.post("/v1/models/break-classifier/predict", json={"entity": STOCK_B}).json()
    assert body["served_by"] == "fallback"
    assert logger.records[-1]["role"] == "FALLBACK"
    routes.BREAKER.open_until.clear()
    routes.BREAKER.failures.clear()


def test_overload_is_shed_with_retry_after(loaded: None, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(routes.SHEDDER, "limit", 0)
    r = client.post("/v1/models/break-classifier/predict", json={"entity": STOCK_B})
    assert r.status_code == 503 and r.headers["retry-after"] == "1"
    assert r.headers["content-type"] == "application/problem+json"


def test_every_prediction_is_logged_and_retries_dedupe(logger: FakeLogger) -> None:
    for i in range(100):
        client.post(
            "/v1/models/break-classifier/predict", json={"entity": STOCK_B | {"break_id": f"b{i}"}}
        )
    rid = str(uuid.uuid4())
    for _ in range(3):  # a caller retrying the same request
        client.post(
            "/v1/models/break-classifier/predict", json={"entity": STOCK_B, "request_id": rid}
        )
    champions = [r for r in logger.records if r["role"] == "CHAMPION"]
    assert len(champions) == 103
    assert len({(r["request_id"], r["role"]) for r in champions}) == 101  # the sink's dedup key
    rec = champions[0]
    assert set(rec["features"]) == set(STATE.models["break-classifier"].signature["features"])
    decoded = inference_log.decode(inference_log.encode(rec, schema_id=7))
    assert decoded["request_id"] == rec["request_id"] and decoded["role"] == "CHAMPION"


def test_challenger_stage_routes_10_percent_and_pairs_every_request(logger: FakeLogger) -> None:
    from app.settings import Settings
    from tessera_models.common.mlflow_utils import set_champion  # noqa: F401  (same registry)

    champion = STATE.models["break-classifier"]
    STATE.roles.setdefault("break-classifier", {})["challenger"] = champion.__class__(
        **{**champion.__dict__, "version": champion.version + 1000}
    )  # a distinct object standing in for v2: same artefacts, different version number
    try:
        q, served = shadow.queue(), []
        for start in range(
            0, 2000, 500
        ):  # drain between chunks, as the worker would between requests
            served += [
                client.post(
                    "/v1/models/break-classifier/predict",
                    json={"entity": STOCK_B | {"break_id": i}},
                ).json()["served_by"]
                for i in IDS[start : start + 500]
            ]
            while not q.empty():
                q.get_nowait()()
        share = served.count("challenger") / len(served)
        assert abs(share - Settings().challenger_pct / 100) < 0.02
        roles = {}
        for r in logger.records:
            roles.setdefault(r["request_id"], set()).add(r["role"])
        assert all(v == {"CHAMPION", "CHALLENGER"} for v in roles.values())  # one pair per request
    finally:
        STATE.roles.pop("break-classifier", None)

"""Online features (P09 step 11): context the caller did not send comes from Feast's feature
server; past the budget, or on error, the response is degraded, never failed."""

from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from test_api import STOCK_B

from app import online
from app.main import app
from app.settings import settings

LEAN = {
    k: v
    for k, v in STOCK_B.items()
    if k not in ("days_since_trade", "existed_yesterday", "ca_within_3d", "sec_break_rate_60d")
}


def _feast(request: httpx.Request) -> httpx.Response:
    """Feast's /get-online-features response shape: one result per requested feature + the key."""
    import json

    body = json.loads(request.content)
    ids = body["entities"]["break_id"]
    names = ["break_id"] + [f.split(":")[1] for f in body["features"]]
    values = {
        "break_id": ids,
        "security_type": ["EQUITY"],
        "days_since_trade": [3],
        "ca_within_3d": [1],
        "unsettled_qty_match": [0],
        "sec_break_rate_60d": [0.02],
        "existed_yesterday": [0],
    }
    results = [{"values": values[n], "statuses": ["PRESENT"] * len(ids)} for n in names]
    return httpx.Response(200, json={"metadata": {"feature_names": names}, "results": results})


@pytest.fixture
def feast(monkeypatch: pytest.MonkeyPatch) -> Any:
    monkeypatch.setenv("TESSERA_MS_FEATURE_SERVER_URL", "http://feast.test")
    monkeypatch.setattr(online, "_client", httpx.AsyncClient(transport=httpx.MockTransport(_feast)))
    settings.cache_clear()  # settings are parsed once per worker: re-read the patched environment
    yield
    monkeypatch.setattr(online, "_client", None)
    settings.cache_clear()


def test_missing_context_is_filled_from_feast(loaded: None, feast: None) -> None:
    body = TestClient(app).post("/v1/models/break-classifier/predict", json={"entity": LEAN}).json()
    assert body["degraded"] is False
    assert body["prediction"] == "MISSED_CORP_ACTION"  # ca_within_3d came from the store


def test_a_slow_feature_store_degrades_instead_of_failing(
    loaded: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    def slow(_: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("over budget")

    monkeypatch.setenv("TESSERA_MS_FEATURE_SERVER_URL", "http://feast.test")
    monkeypatch.setattr(online, "_client", httpx.AsyncClient(transport=httpx.MockTransport(slow)))
    settings.cache_clear()
    r = TestClient(app).post("/v1/models/break-classifier/predict", json={"entity": LEAN})
    assert r.status_code == 200 and r.json()["degraded"] is True
    monkeypatch.setattr(online, "_client", None)
    monkeypatch.delenv("TESSERA_MS_FEATURE_SERVER_URL")
    settings.cache_clear()

"""The /v1 API (P09 steps 3–5): readiness, predictions, batch limit, explain, pins, OpenAPI."""

import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.main import app

STOCK_B = {  # the golden-day missed split: our 2,000 vs the broker's 1,000, split ex-date today
    "kind": "break",
    "break_id": "golden-stock-b",
    "counterparty_id": "PB-ALPHA",
    "break_kind": "QUANTITY",
    "security_type": "EQUITY",
    "our_qty": "2000",
    "their_qty": "1000",
    "our_price": "50",
    "their_price": "50",
    "amount_base": "50000",
    "qty_effect": "50000",
    "days_since_trade": 3,
    "ca_within_3d": True,
    "unsettled_qty_match": False,
    "sec_break_rate_60d": 0.02,
    "existed_yesterday": False,
}
OPENAPI = Path(__file__).resolve().parents[3] / "contracts" / "openapi" / "model-server.v1.json"
client = TestClient(app)


def test_readyz_is_503_until_models_are_loaded(registry: Path) -> None:
    from app.state import STATE

    if not STATE.ready:
        assert client.get("/readyz").status_code == 503


def test_stock_b_is_a_missed_corporate_action(loaded: None) -> None:
    assert client.get("/readyz").status_code == 200
    r = client.post("/v1/models/break-classifier/predict", json={"entity": STOCK_B})
    assert r.status_code == 200, r.text
    body = r.json()
    assert set(body) == {
        "request_id",
        "model_name",
        "model_version",
        "feature_set_version",
        "prediction",
        "probabilities",
        "served_by",
        "degraded",
        "latency_ms",
    }
    assert body["prediction"] == "MISSED_CORP_ACTION"
    assert body["served_by"] == "champion" and body["degraded"] is False
    assert abs(sum(body["probabilities"].values()) - 1) < 1e-5


def test_missing_context_is_reported_as_degraded(loaded: None) -> None:
    lean = {k: v for k, v in STOCK_B.items() if k not in ("days_since_trade", "existed_yesterday")}
    body = client.post("/v1/models/break-classifier/predict", json={"entity": lean}).json()
    assert body["degraded"] is True


def test_batch_limit_and_entity_check(loaded: None) -> None:
    ok = client.post("/v1/models/break-classifier/predict:batch", json={"items": [STOCK_B] * 3})
    assert ok.status_code == 200 and len(ok.json()["results"]) == 3
    big = client.post("/v1/models/break-classifier/predict:batch", json={"items": [STOCK_B] * 1001})
    assert big.status_code == 422 and big.headers["content-type"] == "application/problem+json"
    wrong = client.post("/v1/models/price-anomaly/predict", json={"entity": STOCK_B})
    assert wrong.status_code == 422


def test_explain_adds_up_to_the_margin(loaded: None) -> None:
    body = client.post("/v1/models/break-classifier/explain", json={"entity": STOCK_B}).json()
    total = body["bias"] + sum(c["shap"] for c in body["contributions"])
    assert abs(total - body["margin"]) < 1e-4
    assert body["predicted_class"] == "MISSED_CORP_ACTION"
    assert (
        client.post(
            "/v1/models/price-anomaly/explain",
            json={"entity": {"kind": "price", "security_id": "S1"}},
        ).status_code
        == 409
    )


def test_price_anomaly_scores_a_fat_finger_higher(loaded: None) -> None:
    calm = {"kind": "price", "security_id": "S1", "ret_1d": 0.001, "ret_z_own": 0.1}
    wild = {"kind": "price", "security_id": "S2", "ret_1d": 0.9, "ret_z_own": 90.0}
    s = [
        client.post("/v1/models/price-anomaly/predict", json={"entity": e}).json()["probabilities"][
            "anomaly_score"
        ]
        for e in (calm, wild)
    ]
    assert s[1] > s[0]


def test_models_listing_and_pins(loaded: None) -> None:
    models = {m["name"]: m for m in client.get("/v1/models").json()["models"]}
    assert models["break-classifier"]["training_snapshot_ids"] == {
        "ml_features.break_features": "11"
    }
    assert client.get("/v1/models/nope").status_code == 404
    pinned = client.post(
        "/v1/models/break-classifier/predict", json={"entity": STOCK_B, "model_version": 99}
    )
    assert pinned.status_code == 404


def test_committed_openapi_matches_the_code() -> None:
    """CI diff check (step 3): regenerate with `make model-server-openapi` after a deliberate
    change."""
    generated = app.openapi()
    assert json.loads(OPENAPI.read_text()) == generated
    assert sorted(generated["paths"]) == [
        "/healthz",
        "/metrics",
        "/readyz",
        "/v1/models",
        "/v1/models/{name}",
        "/v1/models/{name}/explain",
        "/v1/models/{name}/predict",
        "/v1/models/{name}/predict:batch",
    ]


@pytest.mark.parametrize("path", ["/healthz"])
def test_liveness(path: str) -> None:
    assert client.get(path).json() == {"status": "ok"}


def test_missing_price_features_score_like_training_zeros(loaded: None) -> None:
    """Training-serving skew guard: the forest was fit with NaN -> 0, so a missing feature must
    score exactly like an explicit 0 (a live run once scored a calm price SUSPECT on NaNs)."""
    lean = {"kind": "price", "security_id": "S9", "ret_1d": 0.01}
    zeros = lean | {
        "ret_z_own": 0.0,
        "ret_vs_sector": 0.0,
        "ret_vs_beta_index": 0.0,
        "vendor_disagreement_bp": 0.0,
        "pct_outside_52w": 0.0,
    }
    s = [
        client.post("/v1/models/price-anomaly/predict", json={"entity": e}).json()
        for e in (lean, zeros)
    ]
    assert s[0]["probabilities"] == s[1]["probabilities"]
    assert s[0]["degraded"] is True and s[1]["degraded"] is False


def test_a_tick_is_scored_as_if_the_day_closed_there(loaded: None) -> None:
    """Flink sends tick_price; with prev_close and ewma_vol_daily (Feast context) the server derives
    ret_1d and ret_z_own with the shared function, so a tick = the EOD feature at that price."""
    tick = {
        "kind": "price",
        "security_id": "S1",
        "tick_price": 110.0,
        "prev_close": 100.0,
        "ewma_vol_daily": 0.01,
        "ret_vs_sector": 0.0,
        "ret_vs_beta_index": 0.0,
        "vendor_disagreement_bp": 0.0,
        "pct_outside_52w": 0.0,
    }
    eod = {k: v for k, v in tick.items() if k not in ("tick_price", "prev_close", "ewma_vol_daily")}
    eod |= {"ret_1d": 0.1, "ret_z_own": 10.0}
    a, b = (
        client.post("/v1/models/price-anomaly/predict", json={"entity": e}).json()
        for e in (tick, eod)
    )
    assert a["probabilities"]["anomaly_score"] == pytest.approx(b["probabilities"]["anomaly_score"])
    assert a["degraded"] is False

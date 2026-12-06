"""Model gate, PSI drift and credit calibration (P08 steps 15–16, 20; deep dive §7, §10, §11).

Expected values are the phase doc's worked tables.
"""

import numpy as np
import pytest

from tessera_models.common.drift import psi, psi_from_shares
from tessera_models.common.gate import GateMetrics, gate
from tessera_models.credit_early_warning.calibrate import brier, brier_skill, fit_platt, platt


def m(macro: float, recalls: dict[str, float]) -> GateMetrics:
    return GateMetrics(macro_f1=macro, recall=recalls)


def test_gate_rule_rejects_a_worse_class_and_accepts_a_better_model() -> None:
    champion = m(0.812, {"TIMING": 0.961, "MISSED_CORP_ACTION": 0.880})
    v15 = m(0.829, {"TIMING": 0.964, "MISSED_CORP_ACTION": 0.855})  # -2.5 pts on missed CA
    verdict = gate(v15, champion)
    assert not verdict.passed
    assert "MISSED_CORP_ACTION" in verdict.reason and "-2.5" in verdict.reason
    better = m(0.830, {"TIMING": 0.962, "MISSED_CORP_ACTION": 0.885})
    assert gate(better, champion).passed


def test_gate_needs_a_strict_macro_f1_gain_and_passes_without_a_champion() -> None:
    champion = m(0.812, {"TIMING": 0.96})
    assert not gate(m(0.812, {"TIMING": 0.97}), champion).passed  # equal is not better
    assert gate(m(0.5, {"TIMING": 0.5}), None).passed  # the first version has nothing to beat
    assert gate(m(0.82, {"TIMING": 0.945}), champion).passed  # -1.5 pts is within the 2-point rule


def test_psi_example() -> None:
    assert round(psi_from_shares([0.2] * 5, [0.10, 0.15, 0.20, 0.25, 0.30]), 4) == 0.1354


def test_psi_on_raw_values_flags_a_doubled_feature() -> None:
    rng = np.random.default_rng(0)
    ref = rng.normal(0, 1, 5000)
    assert psi(ref, rng.normal(0, 1, 5000)) < 0.1
    assert psi(ref, rng.normal(0, 1, 5000) * 2) > 0.2  # step 20: ret_z_own x 2 must alert


def test_platt_and_brier_match_the_doc() -> None:
    assert round(float(platt(0.5, a=-1.8, b=2.6)), 4) == 0.1545
    assert round(float(platt(1.0, a=-1.8, b=2.6)), 4) == 0.3100
    assert round(float(platt(2.0, a=-1.8, b=2.6)), 4) == 0.7311
    p, y = np.array([0.05, 0.10, 0.30, 0.70, 0.20]), np.array([0, 0, 1, 1, 0])
    assert brier(p, y) == pytest.approx(0.1265)
    assert brier(np.full(5, 0.4), y) == pytest.approx(0.24)
    assert round(brier_skill(p, y), 3) == 0.473


def test_calibration_improves_brier() -> None:
    """Over-confident raw scores (class weights distort them) get better after Platt scaling."""
    rng = np.random.default_rng(4)
    true_p = rng.uniform(0, 0.3, 4000)
    y = (rng.random(4000) < true_p).astype(int)
    raw = np.clip(true_p * 2.5, 0, 1)  # e.g. pos_weight inflated every probability
    a, b = fit_platt(raw[:2000], y[:2000])
    assert brier(platt(raw[2000:], a, b), y[2000:]) <= brier(raw[2000:], y[2000:])


def test_credit_gbm_logs_calibrated_metrics(tmp_path: object) -> None:
    from datetime import date, timedelta

    import mlflow
    from mlflow import MlflowClient

    from tessera_models.credit_early_warning.gbm import split_dates, train_credit

    rng = np.random.default_rng(9)
    rows = []
    for q in range(24):  # 6 years of quarter-ends x 120 borrowers
        d = date(2020, 3, 31) + timedelta(days=91 * q)
        for n in range(120):
            head = float(rng.normal(0.15, 0.12))
            p = 1 / (1 + np.exp(12 * head + 0.5))
            rows.append(
                {
                    "as_of_date": d,
                    "loan_id": f"L{n}",
                    "leverage": 5 * (1 - head),
                    "covenant_headroom_pct": head,
                    "interest_coverage": float(rng.uniform(1, 6)),
                    "label_breach_2q": bool(rng.random() < p),
                }
            )
    tr, cal, te = split_dates(sorted({r["as_of_date"] for r in rows}))
    assert tr[-1] + timedelta(days=183) < cal[0] and cal[-1] + timedelta(days=183) < te[0]
    mlflow.set_tracking_uri(f"sqlite:///{tmp_path}/m.db")
    mlflow.set_registry_uri(f"sqlite:///{tmp_path}/m.db")
    res = train_credit(rows, {"ml_features.borrower_features": 1}, artifact_root=f"{tmp_path}/art")
    assert res.metrics["brier_platt"] <= res.metrics["brier_raw"]  # test_calibration_improves_brier
    assert res.metrics["auc_platt"] == pytest.approx(
        res.metrics["auc_raw"]
    )  # monotone: same ranking
    assert res.metrics["auc_raw"] > 0.75
    assert {"brier_mlp", "brier_gru", "auc_mlp", "auc_gru"} <= set(res.metrics)  # §8.5 comparison
    artifacts = {a.path for a in MlflowClient().list_artifacts(res.run_id)}
    assert {"reliability.json", "reliability.png"} <= artifacts


def test_monitoring_flags_an_injected_shift() -> None:
    """Step 20: multiply ret_z_own by 2 for the live window; PSI > 0.2 and an alert is produced."""
    from tessera_models.common.monitoring import (
        alerts,
        feature_drift,
        prediction_drift,
        rolling_macro_f1,
    )

    rng = np.random.default_rng(1)
    ref = [{"ret_z_own": float(z), "ret_1d": float(z) / 100} for z in rng.normal(0, 1, 3000)]
    live = [{"ret_z_own": 2 * float(z), "ret_1d": float(z) / 100} for z in rng.normal(0, 1, 3000)]
    drift = feature_drift(ref, live, ["ret_z_own", "ret_1d"])
    assert drift["ret_z_own"] > 0.2 and drift["ret_1d"] < 0.1
    assert alerts(drift) == ["ret_z_own"]
    assert (
        prediction_drift(
            ["TIMING"] * 60 + ["PRICE_SOURCE"] * 40, ["TIMING"] * 85 + ["PRICE_SOURCE"] * 15
        )
        > 0.2
    )
    classes = ["TIMING", "PRICE_SOURCE"]
    assert (
        rolling_macro_f1([("TIMING", "TIMING"), ("PRICE_SOURCE", "PRICE_SOURCE")], classes) == 1.0
    )

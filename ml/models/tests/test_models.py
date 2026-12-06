"""Break classifier, price anomaly, metrics, time splits and MLflow pinning (P08 steps 9–14).

Expected numbers come from the phase doc (toy matrix, c(256), score table), never from the code.
Training specs use a small generated data set whose classes follow the simulator's rules, and a
throwaway file-based MLflow store, so they need no server.
"""

from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from tessera_models.common.metrics import macro_f1, per_class_recall, top_k_accuracy
from tessera_models.common.timesplit import expanding_folds
from tessera_models.price_anomaly.iforest import avg_path_length, score_from_path
from tessera_models.price_anomaly.rules import rule_hits

# ---- metrics (step 10): the 3-class toy matrix of deep dive §4


def toy() -> tuple[np.ndarray, np.ndarray]:
    cells = {(0, 0): 88, (0, 2): 2, (1, 0): 3, (1, 1): 3, (2, 0): 3, (2, 2): 1}
    y_true, y_pred = [], []
    for (t, p), n in cells.items():
        y_true += [t] * n
        y_pred += [p] * n
    return np.array(y_true), np.array(y_pred)


def test_metrics_toy_matrix() -> None:
    y, p = toy()
    assert round(macro_f1(y, p, n_classes=3), 4) == 0.6363
    assert float(np.mean(y == p)) == pytest.approx(0.92)
    assert per_class_recall(y, p, n_classes=3) == pytest.approx([88 / 90, 0.5, 0.25])


def test_top_k_accuracy_counts_the_second_guess() -> None:
    proba = np.array([[0.55, 0.30, 0.10, 0.05], [0.1, 0.2, 0.7, 0.0]])
    y = np.array([1, 0])  # first: truth is the 2nd choice; second: truth is the 3rd choice
    assert top_k_accuracy(y, proba, k=1) == 0.0
    assert top_k_accuracy(y, proba, k=2) == 0.5


# ---- time splits (step 9)


@settings(max_examples=60, deadline=None)
@given(
    n_days=st.integers(min_value=60, max_value=200),
    gap=st.integers(min_value=1, max_value=7),
    holdout_start=st.integers(min_value=10, max_value=50),
)
def test_timesplit_gap_and_holdout(n_days: int, gap: int, holdout_start: int) -> None:
    days = [date(2026, 1, 1) + timedelta(days=i) for i in range(n_days)]
    holdout = set(days[holdout_start : holdout_start + 7])
    folds = expanding_folds(days, n_folds=3, valid_days=7, gap_days=gap, holdout=holdout)
    assert folds
    for train, valid in folds:
        assert max(train) + timedelta(days=gap) < min(valid)
        assert not (set(train) | set(valid)) & holdout


def test_folds_widen_until_every_class_is_present() -> None:
    days = [date(2026, 1, 1) + timedelta(days=i) for i in range(40)]
    classes = {d: ("RARE" if d == days[2] else "COMMON") for d in days}
    folds = expanding_folds(
        days,
        n_folds=3,
        valid_days=5,
        gap_days=1,
        holdout=set(),
        classes_of=lambda ds: {classes[d] for d in ds},
    )
    for train, _ in folds:
        assert days[2] in train  # the rare class is in every training window


# ---- price anomaly (step 13)


def test_iforest_score_formula() -> None:
    assert round(avg_path_length(256), 4) == 10.2448
    assert score_from_path(avg_path_length(256), 256) == pytest.approx(0.5)
    assert round(score_from_path(4, 256), 3) == 0.763
    assert round(score_from_path(6, 256), 3) == 0.666
    assert round(score_from_path(12, 256), 3) == 0.444


def test_price_rules() -> None:
    base = {
        "days_unchanged": 0,
        "ret_1d": 0.01,
        "ca_flag": False,
        "pct_outside_52w": 0.0,
        "sector_moved": True,
    }
    assert rule_hits(base) == []
    assert rule_hits(base | {"days_unchanged": 3}) == ["STALE"]
    assert rule_hits(base | {"days_unchanged": 3, "sector_moved": False}) == []  # quiet market
    assert rule_hits(base | {"ret_1d": -0.25}) == ["LARGE_MOVE"]
    assert rule_hits(base | {"ret_1d": 0.25, "ca_flag": True}) == []  # a split explains it
    assert rule_hits(base | {"pct_outside_52w": 0.30}) == ["RANGE"]


def test_iforest_ranks_an_injected_outlier_first() -> None:
    from tessera_models.price_anomaly.iforest import fit_score

    rng = np.random.default_rng(7)
    x = rng.normal(0, 0.01, size=(200, 3))
    x[17] = [0.9, 0.9, 0.9]  # a fat finger
    scores = fit_score(x, seed=11)
    assert int(np.argmax(scores)) == 17
    assert scores[17] > 0.6 > float(np.median(scores))


# ---- the break classifier (steps 11, 12, 14)


CLASSES = ["TIMING", "PRICE_SOURCE", "MISSED_CORP_ACTION", "BOOKING_ERROR"]


def synthetic_rows(n: int, seed: int) -> list[dict[str, Any]]:
    """Rows whose class follows the simulator's fingerprints (deep dive §4), with noise."""
    rng = np.random.default_rng(seed)
    rows = []
    for i in range(n):
        label = CLASSES[int(rng.choice(4, p=[0.55, 0.2, 0.1, 0.15]))]
        row: dict[str, Any] = {
            "break_id": f"b{i}",
            "as_of_date": date(2026, 1, 1) + timedelta(days=i % 120),
            "log_abs_amount": float(rng.uniform(5, 14)),
            "amount_sign": int(rng.choice([-1, 1])),
            "days_since_trade": int(rng.integers(0, 10)),
            "qty_ratio": float(rng.uniform(0.7, 1.3)),
            "frac_mv_from_qty": float(rng.uniform(0, 1)),
            "price_diff_bp": float(rng.normal(0, 3)),
            "sec_break_rate_60d": float(rng.uniform(0, 0.1)),
            "ca_within_3d": bool(rng.random() < 0.1),
            "unsettled_qty_match": False,
            "existed_yesterday": bool(rng.random() < 0.3),
            "break_kind": "QUANTITY",
            "security_type": "EQUITY",
            "counterparty_id": "PB-ALPHA",
            "label": label,
        }
        if label == "TIMING":
            row |= {"unsettled_qty_match": bool(rng.random() < 0.9), "days_since_trade": 0}
        elif label == "PRICE_SOURCE":
            row |= {
                "break_kind": "PRICE",
                "price_diff_bp": float(rng.normal(80, 30)),
                "qty_ratio": 1.0,
            }
        elif label == "MISSED_CORP_ACTION":
            row |= {
                "qty_ratio": float(rng.choice([2.0, 0.5, 3.0])),
                "ca_within_3d": True,
                "frac_mv_from_qty": 1.0,
            }
        else:
            row |= {
                "break_kind": str(rng.choice(["QUANTITY", "ONE_SIDED"])),
                "frac_mv_from_qty": 1.0,
            }
        rows.append(row)
    return rows


def test_training_set_respects_label_time() -> None:
    from tessera_models.break_classifier.train import training_rows

    t = datetime(2026, 3, 17, 1, 30, tzinfo=UTC)
    features = [
        {"break_id": "a", "as_of_date": date(2026, 3, 16)},
        {"break_id": "b", "as_of_date": date(2026, 3, 16)},
    ]
    labels = [
        {"break_id": "a", "label": "TIMING", "label_known_from": t},
        {"break_id": "b", "label": "TIMING", "label_known_from": t + timedelta(days=1)},
    ]
    assert [r["break_id"] for r in training_rows(features, labels, cutoff=t)] == ["a"]


def test_shap_efficiency() -> None:
    from tessera_models.break_classifier.explain import contributions, shap_top
    from tessera_models.break_classifier.train import fit_xgboost, matrix

    rows = synthetic_rows(400, seed=1)
    x, y = matrix(rows, CLASSES)
    model = fit_xgboost(x[:300], y[:300], x[300:350], y[300:350], n_classes=len(CLASSES), seed=3)
    contribs, margins = contributions(model, x[350:])
    # bias + sum of contributions = the class margin, per row and class (deep dive §5)
    assert np.abs(contribs.sum(axis=2) - margins).max() < 1e-4
    top = shap_top(contribs[0], x[350], "break_fs_v1", predicted=int(np.argmax(margins[0])), k=5)
    assert len(top) == 5 and abs(top[0]["shap"]) >= abs(top[-1]["shap"])


def test_train_logs_a_pinned_run_and_registers_a_champion(tmp_path: Path) -> None:
    import mlflow
    from mlflow import MlflowClient

    from tessera_models.break_classifier.train import train
    from tessera_models.common.mlflow_utils import set_champion

    mlflow.set_tracking_uri(f"sqlite:///{tmp_path}/mlflow.db")
    mlflow.set_registry_uri(f"sqlite:///{tmp_path}/mlflow.db")
    rows = synthetic_rows(600, seed=2)
    result = train(
        rows,
        CLASSES,
        snapshot_ids={"ml_features.break_features": 123},
        holdout_days=set(),
        artifact_root=str(tmp_path / "art"),
        seed=5,
    )
    run = MlflowClient().get_run(result.run_id)
    assert run.data.tags["iceberg_snapshot.ml_features.break_features"] == "123"
    assert {"git_sha", "image_digest", "feature_set_version"} <= set(run.data.tags)
    m = run.data.metrics
    assert {"macro_f1", "top2_accuracy", "baseline_macro_f1"} <= set(m)
    assert {f"recall_{c}" for c in CLASSES} <= set(m)
    assert m["macro_f1"] > 0.8  # the fingerprints are learnable
    set_champion("break-classifier", result.version)
    champion = MlflowClient().get_model_version_by_alias("break-classifier", "champion")
    assert str(champion.version) == "1"


def _price_row(i: int, ret: float, unchanged: int = 0) -> dict[str, Any]:
    return {
        "security_id": f"S{i}",
        "ret_1d": ret,
        "ret_z_own": ret / 0.01,
        "ret_vs_sector": ret - 0.002,
        "ret_vs_beta_index": ret,
        "vendor_disagreement_bp": None,
        "days_unchanged": unchanged,
        "pct_outside_52w": 0.0,
        "ca_flag": False,
    }


def test_score_day_combines_rules_and_forest() -> None:
    from tessera_models.price_anomaly.model import (
        if_only_catches,
        precision_at_queue,
        recall_at_queue,
        score_day,
    )

    rng = np.random.default_rng(3)
    rows = [_price_row(i, float(rng.normal(0.002, 0.01))) for i in range(150)]
    rows[5] = _price_row(5, 0.35)  # fat finger: rule + forest
    rows[9] = _price_row(9, 0.0, unchanged=4)  # stale while peers moved: rule only
    rows[12] = _price_row(12, 0.09)  # a subtle wrong price: no rule, the forest should queue it
    v = {x.security_id: x for x in score_day(rows, seed=1)}
    assert v["S5"].quality_flag == "SUSPECT" and v["S5"].rule_hits == ["LARGE_MOVE"]
    assert v["S9"].quality_flag == "STALE"
    assert v["S12"].rule_hits == [] and v["S12"].anomaly_rank <= 20
    assert sum(x.quality_flag == "OK" for x in v.values()) >= 125
    faulty = {"S5", "S9", "S12"}
    assert recall_at_queue(list(v.values()), faulty) == 1.0
    assert if_only_catches(list(v.values()), faulty) == 1
    assert 0 < precision_at_queue(list(v.values()), faulty) <= 3 / 20

"""Break-cause classifier: logistic baseline vs XGBoost, time-split, pinned in MLflow (P08 §4).

Pipeline: features joined to labels known by the training cutoff -> time split (train, gap,
validation; test = the fixed holdout, or the latest dates when there is none yet) -> fit both
models with class weights N / (K * n_c) -> macro-F1, per-class recall, top-2 accuracy -> log and
register `break-classifier` (XGBoost) and `break-classifier-baseline` (the Phase 09 fallback).
Features are cast to float32 before training, the precision XGBoost and ONNX use (§4).
"""

import json
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

import mlflow
import numpy as np
import xgboost as xgb
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline, make_pipeline
from sklearn.preprocessing import StandardScaler

from tessera_features.break_features import FEATURE_SET_VERSION
from tessera_features.encode import encode
from tessera_models.common.metrics import macro_f1, per_class_recall, top_k_accuracy
from tessera_models.common.mlflow_utils import start_pinned_run
from tessera_models.common.timesplit import expanding_folds

CLASSES = [
    "TIMING",
    "PRICE_SOURCE",
    "MISSED_CORP_ACTION",
    "BOOKING_ERROR",
    "FX_RATE",
    "FEE_ACCRUAL",
    "UNKNOWN",
]
GAP_DAYS = 7  # embargo: labels near the boundary are confirmed days later (§8)
MODEL = "break-classifier"
BASELINE = "break-classifier-baseline"


@dataclass(frozen=True)
class TrainResult:
    run_id: str
    version: str  # registered version of break-classifier
    baseline_version: str


def training_rows(
    features: list[dict[str, Any]], labels: list[dict[str, Any]], cutoff: datetime
) -> list[dict[str, Any]]:
    """Feature rows with a label known by `cutoff` (labels have knowledge time too, §1)."""
    known = {r["break_id"]: r["label"] for r in labels if r["label_known_from"] <= cutoff}
    return [
        f | {"label": known[f["break_id"]]}
        for f in features
        if f["break_id"] in known and f["as_of_date"] <= cutoff.date()
    ]


def matrix(
    rows: list[dict[str, Any]], classes: list[str], version: str = FEATURE_SET_VERSION
) -> tuple[np.ndarray, np.ndarray]:
    x = np.array([encode(r, version) for r in rows], dtype=np.float32)
    y = np.array([classes.index(r["label"]) for r in rows], dtype=np.int64)
    return x, y


def class_weights(y: np.ndarray, n_classes: int) -> np.ndarray:
    """N / (K * n_c) per row, over the classes present (an absent class has no rows to weigh)."""
    counts = np.bincount(y, minlength=n_classes)
    k = int((counts > 0).sum())
    return np.asarray(len(y) / (k * counts[y]), dtype=np.float32)


def fit_xgboost(
    x: np.ndarray, y: np.ndarray, xv: np.ndarray, yv: np.ndarray, n_classes: int, seed: int
) -> xgb.Booster:
    """Native API with num_class fixed, so a class missing from one window is not an error."""
    params = {
        "objective": "multi:softprob",
        "num_class": n_classes,
        "eta": 0.05,
        "max_depth": 5,
        "subsample": 0.8,
        "colsample_bytree": 0.8,
        "tree_method": "hist",
        "eval_metric": "mlogloss",
        "seed": seed,
        "nthread": 2,
    }
    train = xgb.DMatrix(x, label=y, weight=class_weights(y, n_classes))
    valid = xgb.DMatrix(xv, label=yv)
    return xgb.train(
        params,
        train,
        num_boost_round=1000,
        evals=[(valid, "valid")],
        early_stopping_rounds=50,
        verbose_eval=False,
    )


def predict_xgboost(model: xgb.Booster, x: np.ndarray) -> np.ndarray:
    proba: np.ndarray = model.predict(xgb.DMatrix(x), iteration_range=(0, model.best_iteration + 1))
    return proba


def fit_baseline(x: np.ndarray, y: np.ndarray) -> Pipeline:
    """One-hots are already numeric; impute missing numerics, standardise, balanced classes."""
    return make_pipeline(
        SimpleImputer(strategy="median", keep_empty_features=True),
        StandardScaler(),
        LogisticRegression(class_weight="balanced", max_iter=2000),
    ).fit(x, y)


def predict_baseline(model: Pipeline, x: np.ndarray, n_classes: int) -> np.ndarray:
    """Full K-column probabilities (the pipeline only knows the classes it saw)."""
    out = np.zeros((len(x), n_classes))
    out[:, model.classes_] = model.predict_proba(x)
    return out


def _log_serving(
    booster: xgb.Booster, baseline: Pipeline, xt: np.ndarray, proba: np.ndarray, classes: list[str]
) -> None:
    """ONNX + checksum + signature + golden rows + native booster (P09 step 2). Parity is checked
    here too: a conversion bug stops the version at training time, not in front of a user."""
    from tessera_features.encode import feature_names
    from tessera_models.common.export_onnx import (
        ML_OPSET,
        OPSET,
        export_sklearn,
        export_xgboost,
        log_serving_artefacts,
        onnx_proba,
    )

    onnx_bytes = export_xgboost(booster, xt.shape[1])
    if np.abs(onnx_proba(onnx_bytes, xt) - proba).max() > 1e-6:
        raise ValueError("ONNX parity failed on the test slice: not registering this version")
    signature = {
        "feature_set_version": FEATURE_SET_VERSION,
        "features": feature_names(FEATURE_SET_VERSION),
        "classes": classes,
        "opset": {"": OPSET, "ai.onnx.ml": ML_OPSET},
        "kind": "classifier",
    }
    log_serving_artefacts(onnx_bytes, signature, xt, proba, native_booster=booster)
    base_onnx = export_sklearn(baseline, xt.shape[1])
    import tempfile
    from pathlib import Path

    with tempfile.TemporaryDirectory() as tmp:  # the fallback model, for Phase 09's degrade path
        (Path(tmp) / "baseline.onnx").write_bytes(base_onnx)
        mlflow.log_artifact(str(Path(tmp) / "baseline.onnx"), artifact_path="serving_fallback")


def _split(
    rows: list[dict[str, Any]], holdout_days: set[date]
) -> tuple[list[date], list[date], list[date]]:
    days = sorted({r["as_of_date"] for r in rows})
    test = sorted(holdout_days & set(days)) or days[-max(1, len(days) // 5) :]
    rest = [d for d in days if d not in set(test)]
    ((train, valid),) = expanding_folds(
        rest, n_folds=1, valid_days=max(1, len(rest) // 6), gap_days=GAP_DAYS, holdout=set()
    )
    return train, valid, test


def train(
    rows: list[dict[str, Any]],
    classes: list[str],
    snapshot_ids: dict[str, int],
    holdout_days: set[date],
    artifact_root: str | None = None,
    seed: int = 42,
) -> TrainResult:
    train_d, valid_d, test_d = _split(rows, holdout_days)
    pick = {
        name: [r for r in rows if r["as_of_date"] in set(ds)]
        for name, ds in (("train", train_d), ("valid", valid_d), ("test", test_d))
    }
    (x, y), (xv, yv), (xt, yt) = (matrix(pick[n], classes) for n in ("train", "valid", "test"))
    k = len(classes)
    with start_pinned_run(MODEL, snapshot_ids, FEATURE_SET_VERSION, artifact_root) as run:
        mlflow.log_params(
            {
                "train_window": f"{train_d[0]}..{train_d[-1]}",
                "valid_window": f"{valid_d[0]}..{valid_d[-1]}",
                "test_window": f"{test_d[0]}..{test_d[-1]}",
                "gap_days": GAP_DAYS,
                "seed": seed,
                "n_train": len(y),
                "n_valid": len(yv),
                "n_test": len(yt),
            }
        )
        booster = fit_xgboost(x, y, xv, yv, k, seed)
        baseline = fit_baseline(x, y)
        proba, proba_b = predict_xgboost(booster, xt), predict_baseline(baseline, xt, k)
        pred, pred_b = proba.argmax(axis=1), proba_b.argmax(axis=1)
        metrics = {
            "macro_f1": macro_f1(yt, pred, k),
            "top2_accuracy": top_k_accuracy(yt, proba, 2),
            "baseline_macro_f1": macro_f1(yt, pred_b, k),
            "baseline_top2_accuracy": top_k_accuracy(yt, proba_b, 2),
            "best_iteration": float(booster.best_iteration),
        }
        for c, recall in zip(classes, per_class_recall(yt, pred, k), strict=True):
            if not np.isnan(recall):  # a class with no test examples has no recall to report
                metrics[f"recall_{c}"] = recall
        mlflow.log_metrics(metrics)
        confusion = np.zeros((k, k), dtype=int)
        np.add.at(confusion, (yt, pred), 1)
        mlflow.log_dict({"classes": classes, "matrix": confusion.tolist()}, "confusion_matrix.json")
        mlflow.log_text(json.dumps(classes), "classes.json")
        _log_serving(booster, baseline, xt, proba, classes)
        info = mlflow.xgboost.log_model(booster, name="model", registered_model_name=MODEL)
        # skops (MLflow's safe sklearn format) refuses unlisted types; numpy.dtype is plain data.
        info_b = mlflow.sklearn.log_model(
            baseline,
            name="baseline",
            registered_model_name=BASELINE,
            skops_trusted_types=["numpy.dtype"],
        )
        return TrainResult(
            run.info.run_id,
            str(info.registered_model_version),
            str(info_b.registered_model_version),
        )

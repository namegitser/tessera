"""ONNX parity (P09 step 1; deep dive §2): the served model must equal the trained one.

Probabilities within 1e-6 and identical argmax on 10,000 rows, for the break classifier (XGBoost),
its logistic baseline and the price Isolation Forest. Conversion bugs are real and silent: a
swapped feature or a float64 threshold rounded to float32 gives plausible wrong answers.
"""

from pathlib import Path

import numpy as np
import pytest

from ml_gate.break_classifier_gate import CLASSES, synthetic_rows
from tessera_models.break_classifier.train import fit_baseline, fit_xgboost, matrix, predict_xgboost
from tessera_models.common.export_onnx import (
    export_sklearn,
    export_xgboost,
    onnx_iforest_scores,
    onnx_proba,
)
from tessera_models.price_anomaly.iforest import fit_reference

N_ROWS = 10_000


@pytest.fixture(scope="module")
def data() -> tuple[np.ndarray, np.ndarray]:
    x, y = matrix(synthetic_rows(N_ROWS + 600, seed=21), CLASSES)
    return x, y


def test_xgboost_parity(data: tuple[np.ndarray, np.ndarray]) -> None:
    x, y = data
    model = fit_xgboost(x[:400], y[:400], x[400:600], y[400:600], len(CLASSES), seed=1)
    native = predict_xgboost(model, x[600:])
    onnx = onnx_proba(export_xgboost(model, x.shape[1]), x[600:])
    assert np.abs(onnx - native).max() <= 1e-6
    assert (onnx.argmax(1) == native.argmax(1)).all()


def test_logistic_baseline_parity(data: tuple[np.ndarray, np.ndarray]) -> None:
    x, y = data
    model = fit_baseline(x[:600], y[:600])
    native = model.predict_proba(x[600:])
    onnx = onnx_proba(export_sklearn(model, x.shape[1]), x[600:])
    assert np.abs(onnx - native).max() <= 1e-6
    assert (onnx.argmax(1) == native.argmax(1)).all()


def test_isolation_forest_parity() -> None:
    rng = np.random.default_rng(5)
    x = rng.normal(0, 0.01, size=(N_ROWS, 8)).astype(np.float32)
    model = fit_reference(x[:2000], seed=3)
    native = -model.score_samples(x)  # the anomaly score s that Tessera ranks by
    onnx = onnx_iforest_scores(export_sklearn(model, x.shape[1]), x)
    assert np.abs(onnx - native).max() <= 1e-6


def test_training_logs_the_serving_artefacts(tmp_path: Path) -> None:
    """Step 2: model.onnx, model.onnx.sha256, signature.json, golden_predictions.parquet and
    model.ubj."""
    import mlflow
    from mlflow import MlflowClient

    from tessera_models.break_classifier.train import train

    mlflow.set_tracking_uri(f"sqlite:///{tmp_path}/m.db")
    mlflow.set_registry_uri(f"sqlite:///{tmp_path}/m.db")
    result = train(
        synthetic_rows(600, seed=2), CLASSES, {"t": 1}, set(), str(tmp_path / "a"), seed=5
    )
    names = {a.path for a in MlflowClient().list_artifacts(result.run_id, "serving")}
    assert names == {
        f"serving/{n}"
        for n in (
            "model.onnx",
            "model.onnx.sha256",
            "signature.json",
            "golden_predictions.parquet",
            "model.ubj",
        )
    }

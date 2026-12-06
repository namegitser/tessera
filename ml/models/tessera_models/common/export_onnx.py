"""ONNX export, parity and serving artefacts (P09 steps 1–2; deep dive §2).

Every served version carries five artefacts under `serving/` in its MLflow run:
- model.onnx + model.onnx.sha256: what the server runs, and the checksum it verifies at load;
- signature.json: ordered feature names, feature-set version, classes and opsets (ONNX inputs
  are positional: a swapped column gives plausible wrong answers);
- golden_predictions.parquet: 50 reference inputs and outputs, re-checked before a hot swap;
- model.ubj: the native XGBoost booster, for /explain (TreeSHAP needs the trees, not ONNX).
"""

import hashlib
import json
import tempfile
from pathlib import Path
from typing import Any

import numpy as np
import onnxruntime as ort
import pyarrow as pa
import pyarrow.parquet as pq

OPSET = 15  # default domain
ML_OPSET = 3  # ai.onnx.ml (tree ensembles)
IFOREST_OFFSET = (
    -0.5
)  # sklearn offset_ with contamination="auto": decision = score_samples - offset
GOLDEN_ROWS = 50


def best_trees(model: Any) -> Any:
    """Early stopping keeps training past the best round: native predict stops at best_iteration,
    but the booster holds every tree. Serve exactly the trees that were evaluated."""
    best = getattr(model, "best_iteration", None)
    return model if best is None else model[: best + 1]


def export_xgboost(model: Any, n_features: int) -> bytes:
    """A whole booster becomes one TreeEnsembleClassifier node (softmax post-transform)."""
    from onnxmltools import convert_xgboost
    from onnxmltools.convert.common.data_types import FloatTensorType

    onnx_model = convert_xgboost(
        best_trees(model),
        initial_types=[("input", FloatTensorType([None, n_features]))],
        target_opset=OPSET,
    )
    return bytes(onnx_model.SerializeToString())


def export_sklearn(model: Any, n_features: int) -> bytes:
    """Pipelines and Isolation Forests via skl2onnx; classifiers without ZipMap (a plain [N, K]
    probability tensor, not a list of dicts)."""
    from skl2onnx import convert_sklearn
    from skl2onnx.common.data_types import FloatTensorType

    options = {id(model): {"zipmap": False}} if hasattr(model, "predict_proba") else None
    onnx_model = convert_sklearn(
        model,
        initial_types=[("input", FloatTensorType([None, n_features]))],
        options=options,
        target_opset={"": OPSET, "ai.onnx.ml": ML_OPSET},
    )
    return bytes(onnx_model.SerializeToString())


def session(onnx_bytes: bytes) -> ort.InferenceSession:
    return ort.InferenceSession(onnx_bytes, providers=["CPUExecutionProvider"])


def onnx_proba(onnx_bytes: bytes, x: np.ndarray) -> np.ndarray:
    """Classifiers return [label, probabilities]."""
    out = session(onnx_bytes).run(None, {"input": x.astype(np.float32)})
    return np.asarray(out[1])


def onnx_iforest_scores(onnx_bytes: bytes, x: np.ndarray) -> np.ndarray:
    """Anomaly score s = -score_samples = -(decision + offset).

    The graph outputs [label, decision]."""
    out = session(onnx_bytes).run(None, {"input": x.astype(np.float32)})
    return -(np.asarray(out[1]).ravel() + IFOREST_OFFSET)


def log_serving_artefacts(
    onnx_bytes: bytes,
    signature: dict[str, Any],
    x_golden: np.ndarray,
    golden_out: np.ndarray,
    native_booster: Any | None = None,
) -> None:
    """Write the artefacts and log them under `serving/` in the active MLflow run."""
    import mlflow

    with tempfile.TemporaryDirectory() as tmp:
        d = Path(tmp)
        (d / "model.onnx").write_bytes(onnx_bytes)
        (d / "model.onnx.sha256").write_text(hashlib.sha256(onnx_bytes).hexdigest() + "\n")
        (d / "signature.json").write_text(json.dumps(signature, indent=2))
        rows = x_golden[:GOLDEN_ROWS].astype(np.float32)
        out = np.atleast_2d(golden_out[:GOLDEN_ROWS].T).T
        table = {f"x{i}": rows[:, i] for i in range(rows.shape[1])}
        table |= {f"y{j}": out[:, j].astype(np.float64) for j in range(out.shape[1])}
        pq.write_table(pa.table(table), d / "golden_predictions.parquet")
        if native_booster is not None:
            best_trees(native_booster).save_model(str(d / "model.ubj"))
        mlflow.log_artifacts(str(d), artifact_path="serving")

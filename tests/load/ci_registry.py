"""A throwaway MLflow registry for the nightly load test (CI has no MLflow server).

    MLFLOW_TRACKING_URI=sqlite:///mlruns.db uv run python tests/load/ci_registry.py

Registers a price-anomaly version with its serving artefacts and promotes it, so the model server
starts exactly as in production: by alias, verified by checksum, signature and golden rows.
"""

import json
from pathlib import Path

import mlflow
import numpy as np

from tessera_features.encode import encode
from tessera_models.common.mlflow_utils import set_champion, start_pinned_run
from tessera_models.price_anomaly.iforest import fit_reference
from tessera_models.price_anomaly.model import log_price_serving

FIXTURES = Path(__file__).with_name("fixtures") / "prices.json"

if __name__ == "__main__":
    rows = json.loads(FIXTURES.read_text())
    x = np.array([encode(r, "price_fs_v1") for r in rows], dtype=np.float64)
    with start_pinned_run("price-anomaly", {"fixture": 1}, "price_fs_v1"):
        model = fit_reference(x, seed=42)
        log_price_serving(model, x)
        info = mlflow.sklearn.log_model(
            model,
            name="model",
            registered_model_name="price-anomaly",
            skops_trusted_types=["numpy.dtype", "sklearn.tree._tree.Tree"],
        )
    set_champion("price-anomaly", str(info.registered_model_version))
    print(f"price-anomaly v{info.registered_model_version} @champion")

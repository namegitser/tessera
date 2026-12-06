"""A throwaway MLflow registry with both models registered and promoted, then loaded."""

from collections.abc import Iterator
from pathlib import Path

import mlflow
import numpy as np
import pytest

from ml_gate.break_classifier_gate import CLASSES, synthetic_rows


@pytest.fixture(scope="session")
def registry(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Path]:
    from mlflow import MlflowClient

    from tessera_models.break_classifier.train import train
    from tessera_models.common.mlflow_utils import set_champion, start_pinned_run
    from tessera_models.price_anomaly.iforest import fit_reference
    from tessera_models.price_anomaly.model import log_price_serving

    root = tmp_path_factory.mktemp("registry")
    uri = f"sqlite:///{root}/mlflow.db"
    mp = pytest.MonkeyPatch()
    mp.setenv("MLFLOW_TRACKING_URI", uri)
    mp.setenv("TESSERA_MS_CACHE_DIR", str(root / "cache"))
    mlflow.set_tracking_uri(uri)
    mlflow.set_registry_uri(uri)
    result = train(
        synthetic_rows(900, seed=4),
        CLASSES,
        {"ml_features.break_features": 11},
        set(),
        str(root / "art"),
        seed=5,
    )
    set_champion("break-classifier", result.version)
    x = np.random.default_rng(1).normal(0, 0.01, size=(300, 8))
    with start_pinned_run(
        "price-anomaly", {"ml_features.price_anomaly_features": 7}, "price_fs_v1", str(root / "art")
    ):
        model = fit_reference(x, seed=2)
        log_price_serving(model, x)
        info = mlflow.sklearn.log_model(
            model,
            name="model",
            registered_model_name="price-anomaly",
            skops_trusted_types=["numpy.dtype", "sklearn.tree._tree.Tree"],
        )
    set_champion("price-anomaly", str(info.registered_model_version))
    assert MlflowClient().get_model_version_by_alias("price-anomaly", "champion")
    yield root
    mp.undo()


@pytest.fixture(scope="session")
def loaded(registry: Path) -> Iterator[None]:
    from app.main import load_all
    from app.settings import Settings
    from app.state import STATE

    load_all(Settings())
    yield
    STATE.models.clear()
    STATE.ready = False

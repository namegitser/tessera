"""Model lifecycle (P09 steps 7–8; deep dive §5): staged load, verify, warm, swap, rollback window.

Uses its own throwaway registry with price-anomaly versions (fast to train), so moving aliases here
never disturbs the API specs' registry.
"""

import json
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import mlflow
import numpy as np
import pytest

from app import registry
from app.lifecycle import MAX_VERSIONS, ROLLBACK_WINDOW, poll_once
from app.state import ServingState


def _version(tamper: str | None = None) -> str:
    """Register one price-anomaly version, optionally with a broken artefact."""
    from tessera_models.common.mlflow_utils import start_pinned_run
    from tessera_models.price_anomaly.iforest import fit_reference
    from tessera_models.price_anomaly.model import log_price_serving

    x = np.random.default_rng(len(tamper or "")).normal(0, 0.01, size=(200, 8))
    with start_pinned_run("price-anomaly", {"t": 1}, "price_fs_v1") as run:
        model = fit_reference(x, seed=3)
        log_price_serving(model, x)
        info = mlflow.sklearn.log_model(
            model,
            name="model",
            registered_model_name="price-anomaly",
            skops_trusted_types=["numpy.dtype", "sklearn.tree._tree.Tree"],
        )
    if tamper:
        _tamper(run.info.run_id, tamper)
    return str(info.registered_model_version)


def _tamper(run_id: str, how: str) -> None:
    from mlflow.artifacts import download_artifacts

    local = Path(download_artifacts(run_id=run_id, artifact_path="serving"))
    if how == "feature_order":
        sig = json.loads((local / "signature.json").read_text())
        sig["features"] = list(reversed(sig["features"]))
        (local / "signature.json").write_text(json.dumps(sig))
    elif how == "golden":
        import pyarrow as pa
        import pyarrow.parquet as pq

        t = pq.read_table(local / "golden_predictions.parquet").to_pydict()
        t["y0"] = [v + 0.1 for v in t["y0"]]
        pq.write_table(pa.table(t), local / "golden_predictions.parquet")
    elif how == "corrupt":
        (local / "model.onnx").write_bytes(
            (local / "model.onnx").read_bytes()[:-10] + b"0123456789"
        )
    client = mlflow.MlflowClient()
    for name in ("signature.json", "golden_predictions.parquet", "model.onnx"):
        client.log_artifact(run_id, str(local / name), artifact_path="serving")


@pytest.fixture
def fresh(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    uri = f"sqlite:///{tmp_path}/m.db"
    monkeypatch.setenv("MLFLOW_TRACKING_URI", uri)
    mlflow.set_tracking_uri(uri)
    mlflow.set_registry_uri(uri)
    yield tmp_path


@pytest.mark.parametrize(
    ("tamper", "message"),
    [
        ("feature_order", "signature"),
        ("golden", "golden"),
        ("corrupt", "checksum"),
    ],
)
def test_a_broken_version_is_rejected(fresh: Path, tamper: str, message: str) -> None:
    version = _version(tamper)
    with pytest.raises(registry.ModelLoadError, match=message):
        registry.load("price-anomaly", int(version), str(fresh / "cache"))


def _settings(fresh: Path) -> Any:
    from app.settings import Settings

    return Settings(models=["price-anomaly"], cache_dir=str(fresh / "cache"))


def test_alias_move_hot_swaps_and_keeps_the_previous_version(fresh: Path) -> None:
    from tessera_models.common.mlflow_utils import set_champion

    v1, v2 = _version(), _version()
    set_champion("price-anomaly", v1)
    state, now = ServingState(), datetime(2026, 3, 17, 18, 0, tzinfo=UTC)
    assert poll_once(state, _settings(fresh), now) == {"price-anomaly": f"loaded v{v1}"}
    assert state.ready and state.models["price-anomaly"].version == int(v1)
    set_champion("price-anomaly", v2)
    report = poll_once(state, _settings(fresh), now + timedelta(seconds=60))
    assert report == {"price-anomaly": f"swapped v{v1} -> v{v2}"}
    assert state.models["price-anomaly"].version == int(v2)
    assert state.previous["price-anomaly"][0].version == int(v1)  # instant rollback for 15 min
    poll_once(
        state,
        _settings(fresh),
        now + timedelta(seconds=60) + ROLLBACK_WINDOW + timedelta(seconds=1),
    )
    assert "price-anomaly" not in state.previous  # then unloaded


def test_a_failed_load_keeps_serving_and_is_not_retried(fresh: Path) -> None:
    from tessera_models.common.mlflow_utils import set_champion

    good, bad = _version(), _version("corrupt")
    set_champion("price-anomaly", good)
    state, now = ServingState(), datetime(2026, 3, 17, 18, 0, tzinfo=UTC)
    poll_once(state, _settings(fresh), now)
    set_champion("price-anomaly", bad)
    report = poll_once(state, _settings(fresh), now + timedelta(seconds=60))
    assert report["price-anomaly"].startswith(f"rejected v{bad}")
    assert state.models["price-anomaly"].version == int(good)  # never half-loaded
    assert poll_once(state, _settings(fresh), now + timedelta(seconds=120)) == {
        "price-anomaly": "unchanged"
    }


def test_a_fourth_version_is_refused(fresh: Path) -> None:
    from tessera_models.common.mlflow_utils import set_champion

    v = [_version() for _ in range(4)]
    state, now = ServingState(), datetime(2026, 3, 17, 18, 0, tzinfo=UTC)
    set_champion("price-anomaly", v[0])
    poll_once(state, _settings(fresh), now)
    set_champion("price-anomaly", v[1])
    poll_once(state, _settings(fresh), now)  # champion v1, previous v0
    state.pinned[("price-anomaly", int(v[2]))] = registry.load(
        "price-anomaly", int(v[2]), str(fresh / "c")
    )
    assert MAX_VERSIONS == 3
    set_champion("price-anomaly", v[3])
    report = poll_once(state, _settings(fresh), now)
    assert report["price-anomaly"].startswith("refused")  # budget: champion + previous + pinned
    assert state.models["price-anomaly"].version == int(v[1])

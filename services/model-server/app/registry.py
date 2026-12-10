"""Model resolution and loading (P09 deep dive §5, step 4).

alias -> version -> the run's `serving/` artefacts. A version is only served after its checksum
matches, its signature names the feature set the server computes, and its golden predictions
reproduce within 1e-5 on the loaded session (which also warms it up).
"""

import hashlib
import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow.parquet as pq
from mlflow import MlflowClient
from mlflow.artifacts import download_artifacts

from app import runtime
from tessera_features.encode import feature_names


class ModelLoadError(RuntimeError):
    pass


@dataclass
class LoadedModel:
    name: str
    version: int
    aliases: list[str]
    signature: dict[str, Any]
    session: Any
    run_id: str
    snapshot_ids: dict[str, str]
    metrics: dict[str, float]
    booster_path: Path | None
    fallback: Any = None  # baseline ONNX session from the same run (the degrade path)
    loaded_at: datetime = field(default_factory=lambda: datetime.now(UTC))

    @property
    def kind(self) -> str:
        return str(self.signature["kind"])

    @property
    def feature_set_version(self) -> str:
        return str(self.signature["feature_set_version"])


def resolve(name: str, alias: str, pinned: int | None = None) -> int:
    client = MlflowClient()
    if pinned is not None:
        return int(client.get_model_version(name, str(pinned)).version)
    return int(client.get_model_version_by_alias(name, alias).version)


def load(name: str, version: int, cache_dir: str) -> LoadedModel:
    client = MlflowClient()
    mv = client.get_model_version(name, str(version))
    if not mv.run_id:
        raise ModelLoadError(f"{name} v{version} has no run, so no serving artefacts")
    target = Path(cache_dir) / name / str(version)
    target.mkdir(parents=True, exist_ok=True)
    local = Path(
        download_artifacts(run_id=mv.run_id, artifact_path="serving", dst_path=str(target))
    )
    onnx_bytes = (local / "model.onnx").read_bytes()
    expected = (local / "model.onnx.sha256").read_text().strip()
    if hashlib.sha256(onnx_bytes).hexdigest() != expected:
        raise ModelLoadError(f"{name} v{version}: checksum mismatch")
    signature: dict[str, Any] = json.loads((local / "signature.json").read_text())
    if signature["features"] != feature_names(signature["feature_set_version"]):
        raise ModelLoadError(f"{name} v{version}: signature differs from the server's feature set")
    session = runtime.make_session(onnx_bytes)
    golden = pq.read_table(local / "golden_predictions.parquet").to_pydict()
    x = np.array([golden[f"x{i}"] for i in range(len(signature["features"]))], dtype=np.float32).T
    y = np.array([golden[k] for k in sorted(golden) if k.startswith("y")]).T
    if np.abs(runtime.run(session, x, signature["kind"]) - y).max() > 1e-5:
        raise ModelLoadError(f"{name} v{version}: golden predictions do not reproduce")
    run = client.get_run(mv.run_id)
    booster = local / "model.ubj"
    fallback = None
    # classifiers carry their logistic baseline; the forest has none. List first: downloading a
    # missing path from the MLflow artefact proxy stalls instead of failing fast.
    if any(
        a.path.endswith("baseline.onnx")
        for a in client.list_artifacts(mv.run_id, "serving_fallback")
    ):
        fb = Path(
            download_artifacts(
                run_id=mv.run_id, artifact_path="serving_fallback", dst_path=str(target)
            )
        )
        fallback = runtime.make_session((fb / "baseline.onnx").read_bytes())
    return LoadedModel(
        name=name,
        version=int(version),
        aliases=list(client.get_model_version(name, str(version)).aliases),
        signature=signature,
        session=session,
        run_id=mv.run_id,
        snapshot_ids={
            k.removeprefix("iceberg_snapshot."): v
            for k, v in run.data.tags.items()
            if k.startswith("iceberg_snapshot.")
        },
        metrics=dict(run.data.metrics),
        booster_path=booster if booster.exists() else None,
        fallback=fallback,
    )

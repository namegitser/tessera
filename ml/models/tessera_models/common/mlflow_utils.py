"""Pinned MLflow runs and registry aliases (P08 deep dive §9, §10).

Every run records the exact data (Iceberg snapshot id per input table), code (git SHA) and
libraries (image digest), plus the feature-set version, so a model can be rebuilt byte for byte.
"""

import os
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager

import mlflow
from mlflow import MlflowClient
from mlflow.entities import Run


def git_sha() -> str:
    if sha := os.environ.get("GIT_SHA"):
        return sha
    try:
        return subprocess.run(  # noqa: S603
            ["git", "rev-parse", "HEAD"],  # noqa: S607
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


@contextmanager
def start_pinned_run(
    experiment: str,
    snapshot_ids: dict[str, int],
    feature_set_version: str,
    artifact_location: str | None = None,
) -> Iterator[Run]:
    if mlflow.get_experiment_by_name(experiment) is None:
        mlflow.create_experiment(experiment, artifact_location=artifact_location)
    mlflow.set_experiment(experiment)
    with mlflow.start_run() as run:
        mlflow.set_tags({f"iceberg_snapshot.{t}": str(s) for t, s in snapshot_ids.items()})
        mlflow.set_tags(
            {
                "git_sha": git_sha(),
                # Set by the image build; a laptop run says so instead of pretending to be pinned.
                "image_digest": os.environ.get("IMAGE_DIGEST", "local-dev"),
                "feature_set_version": feature_set_version,
            }
        )
        yield run


def set_champion(model_name: str, version: str) -> None:
    """A human decision in this phase: the gate only tags VALIDATED (deep dive §10)."""
    MlflowClient().set_registered_model_alias(model_name, "champion", version)


def record_gate(model_name: str, version: str, metric_keys: list[str]) -> str:
    """Gate a new version against @champion using both runs' holdout metrics; tag the version
    VALIDATED or REJECTED with the reason (deep dive §10). Moving the alias stays human."""
    from tessera_models.common.gate import GateMetrics, gate

    client = MlflowClient()

    def metrics_of(v: str) -> GateMetrics:
        m = client.get_run(client.get_model_version(model_name, v).run_id).data.metrics
        return GateMetrics(
            macro_f1=m.get(metric_keys[0], 0.0),
            recall={k.removeprefix("recall_"): x for k, x in m.items() if k.startswith("recall_")},
        )

    try:
        champion: GateMetrics | None = metrics_of(
            str(client.get_model_version_by_alias(model_name, "champion").version)
        )
    except mlflow.exceptions.MlflowException:
        champion = None
    verdict = gate(metrics_of(version), champion)
    status = "VALIDATED" if verdict.passed else "REJECTED"
    client.set_model_version_tag(model_name, version, "validation", status)
    client.set_model_version_tag(model_name, version, "validation_reason", verdict.reason)
    return f"{status}: {verdict.reason}"

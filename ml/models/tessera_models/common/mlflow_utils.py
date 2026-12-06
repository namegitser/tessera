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

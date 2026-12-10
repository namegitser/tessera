"""Train and register the P08 models from the lakehouse (steps 11, 13, 14; deep dive §4, §6, §9).

    make ml-train [CUTOFF=2026-03-18T01:30:00+00:00]      # MLflow at MLFLOW_TRACKING_URI

1. Pin the current Iceberg snapshot of every input table; the ids go into the MLflow run tags,
   so `SELECT ... VERSION AS OF <id>` re-reads exactly the training data.
2. break-classifier (+ baseline): feature rows joined to labels known by CUTOFF. It refuses to
   train on fewer than MIN_LABELLED rows or a single class, and says so: a model fit on a
   handful of rows would pass for a real one.
3. price-anomaly: a reference Isolation Forest fit on the price-feature history.
A human sets @champion afterwards (step 14): `make ml-champion MODEL=… VERSION=…`.
"""

from datetime import UTC, datetime
from typing import Any

import mlflow
import numpy as np
from pyspark.sql import SparkSession

from tessera_features.encode import encode
from tessera_features.price_features import FEATURE_SET_VERSION as PRICE_FS
from tessera_models.break_classifier.train import CLASSES, train, training_rows
from tessera_models.common.mlflow_utils import record_gate, start_pinned_run
from tessera_models.price_anomaly.iforest import fit_reference
from tessera_models.price_anomaly.model import log_price_serving

BREAK_FEATURES = "tessera.ml_features.break_features"
BREAK_LABELS = "tessera.ml_features.break_labels"
PRICE_FEATURES = "tessera.ml_features.price_anomaly_features"
BORROWER_FEATURES = "tessera.ml_features.borrower_features"
BORROWER_LABELS = "tessera.ml_features.borrower_labels"
TAG_RETAIN_DAYS = 3650  # a registered model's training data outlives snapshot expiry (§9)
MIN_LABELLED = 100
SEED = 42


def current_snapshot(spark: SparkSession, table: str) -> int:
    row = spark.sql(
        f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1"  # noqa: S608 (table = module constant)
    ).first()
    return -1 if row is None else int(row[0])  # -1: the table was never written


def tag_snapshots(spark: SparkSession, snaps: dict[str, int], model: str, version: str) -> None:
    """Iceberg tag per input snapshot, e.g. `break-classifier-v3`: tagged snapshots survive the
    maintenance DAG's expiry, so `VERSION AS OF` still works for an old model (deep dive §9)."""
    for table, snapshot in snaps.items():
        if snapshot > 0:
            spark.sql(
                f"ALTER TABLE tessera.{table} CREATE OR REPLACE TAG `{model}-v{version}` "
                f"AS OF VERSION {snapshot} RETAIN {TAG_RETAIN_DAYS} DAYS"
            )


def _rows(spark: SparkSession, table: str) -> list[dict[str, Any]]:
    return [r.asDict() for r in spark.table(table).collect()]


def train_break_classifier(spark: SparkSession, cutoff: datetime) -> str:
    snaps = {
        t.removeprefix("tessera."): current_snapshot(spark, t)
        for t in (BREAK_FEATURES, BREAK_LABELS)
    }
    labels = [
        r | {"label_known_from": r["label_known_from"].astimezone(UTC)}
        for r in _rows(spark, BREAK_LABELS)
    ]
    rows = training_rows(_rows(spark, BREAK_FEATURES), labels, cutoff)
    classes = {r["label"] for r in rows}
    if len(rows) < MIN_LABELLED or len(classes) < 2:
        return (
            f"break-classifier: skipped, {len(rows)} labelled rows and {len(classes)} classes"
            f" (need {MIN_LABELLED}+ and 2+)"
        )
    result = train(rows, CLASSES, snaps, holdout_days=set(), seed=SEED)
    tag_snapshots(spark, snaps, "break-classifier", result.version)
    verdict = record_gate("break-classifier", result.version, ["macro_f1"])
    return (
        f"break-classifier: run {result.run_id}, version {result.version}"
        f" (baseline {result.baseline_version}); {verdict}"
    )


def train_price_anomaly(spark: SparkSession) -> str:
    rows = _rows(spark, PRICE_FEATURES)
    if len(rows) < 50:
        return f"price-anomaly: skipped, {len(rows)} feature rows (need 50+)"
    x = np.array([encode(r, PRICE_FS) for r in rows], dtype=np.float64)
    snaps = {PRICE_FEATURES.removeprefix("tessera."): current_snapshot(spark, PRICE_FEATURES)}
    with start_pinned_run("price-anomaly", snaps, PRICE_FS) as run:
        days = sorted({r["as_of_date"] for r in rows})
        mlflow.log_params(
            {"window": f"{days[0]}..{days[-1]}", "n_rows": len(rows), "n_trees": 100, "seed": SEED}
        )
        reference = fit_reference(x, seed=SEED)
        log_price_serving(reference, x)  # ONNX + checksum + signature + golden rows (P09)
        info = mlflow.sklearn.log_model(
            reference,
            name="model",
            registered_model_name="price-anomaly",  # sklearn tree internals: safe
            skops_trusted_types=["numpy.dtype", "sklearn.tree._tree.Tree"],
        )
    version = str(info.registered_model_version)
    tag_snapshots(spark, snaps, "price-anomaly", version)
    return f"price-anomaly: run {run.info.run_id}, version {version}"


def train_credit_model(spark: SparkSession, cutoff: datetime) -> str:
    from tessera_models.credit_early_warning.gbm import train_credit

    snaps = {
        t.removeprefix("tessera."): current_snapshot(spark, t)
        for t in (BORROWER_FEATURES, BORROWER_LABELS)
    }
    labels = {
        (r["loan_id"], r["as_of_date"]): r["label_breach_2q"]
        for r in _rows(spark, BORROWER_LABELS)
        if r["label_known_from"] is not None and r["label_known_from"].astimezone(UTC) <= cutoff
    }
    rows = [
        r | {"label_breach_2q": labels[(r["loan_id"], r["as_of_date"])]}
        for r in _rows(spark, BORROWER_FEATURES)
        if (r["loan_id"], r["as_of_date"]) in labels
    ]
    positives = sum(r["label_breach_2q"] for r in rows)
    days = len({r["as_of_date"] for r in rows})
    if len(rows) < MIN_LABELLED or positives < 10 or days < 8:
        return (
            f"credit-early-warning: skipped, {len(rows)} labelled rows, {positives} breaches, "
            f"{days} dates (need {MIN_LABELLED}+, 10+, 8+ for train/calibration/test slices)"
        )
    result = train_credit(rows, snaps, seed=SEED)
    tag_snapshots(spark, snaps, "credit-early-warning", result.version)
    return f"credit-early-warning: run {result.run_id}, version {result.version}"


def main() -> None:  # pragma: no cover (needs the live stack and MLflow)
    import argparse

    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description="train and register the P08 models")
    parser.add_argument(
        "--cutoff",
        type=datetime.fromisoformat,
        default=None,
        help="labels known by this UTC time (default: now)",
    )
    args = parser.parse_args()
    spark = build_session(Settings(), "ml_train")
    print(train_break_classifier(spark, args.cutoff or datetime.now(UTC)))
    print(train_price_anomaly(spark))
    print(train_credit_model(spark, args.cutoff or datetime.now(UTC)))


if __name__ == "__main__":
    main()

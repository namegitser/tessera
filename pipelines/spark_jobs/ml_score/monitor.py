"""ml_monitoring: drift and performance of the champions (P08 step 20; deep dive §11).

    python -m spark_jobs.ml_score.monitor --date 2026-03-17

Reference = the champion's training window (its MLflow run's `train_window` / `window` param);
live = the last 20 business days of feature partitions up to D. Writes ml_features.monitoring_daily
and raises one SEV3 digest incident per drifting feature (PSI > 0.2). Non-blocking, like scoring:
a failure is reported, never a red close.
"""

from datetime import date, timedelta
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as func

from spark_jobs.ml_score.score import resolve
from tessera_features.encode import feature_set
from tessera_models.break_classifier.train import CLASSES
from tessera_models.common.monitoring import (
    WINDOW_BD,
    alerts,
    feature_drift,
    prediction_drift,
    rolling_macro_f1,
)

OUT = "tessera.ml_features.monitoring_daily"
SOURCES = {  # model -> (feature table, feature set, training-window param)
    "price-anomaly": ("tessera.ml_features.price_anomaly_features", "price_fs_v1", "window"),
    "break-classifier": ("tessera.ml_features.break_features", "break_fs_v1", "train_window"),
}


def window_start(d: date, business_days: int = WINDOW_BD) -> date:
    start, n = d, 1
    while n < business_days:
        start -= timedelta(days=1)
        n += start.weekday() < 5
    return start


def _between(
    spark: SparkSession, table: str, column: str, lo: date, hi: date
) -> list[dict[str, Any]]:
    return [
        r.asDict() for r in spark.table(table).where(func.col(column).between(lo, hi)).collect()
    ]


def monitor_model(
    spark: SparkSession, model: str, version: str, train_window: str, d: date
) -> list[dict[str, Any]]:
    table, fs, _ = SOURCES[model]
    lo, hi = (date.fromisoformat(x) for x in train_window.split(".."))
    reference = _between(spark, table, "as_of_date", lo, hi)
    live = _between(spark, table, "as_of_date", window_start(d), d)
    drift = feature_drift(reference, live, feature_set(fs)["numeric"])
    flagged = set(alerts(drift))
    rows = [
        {
            "model_name": model,
            "model_version": version,
            "as_of_date": d,
            "metric": "feature_psi",
            "feature": f,
            "value": v,
            "alert": f in flagged,
        }
        for f, v in sorted(drift.items())
    ]
    if model == "break-classifier":
        facts = _between(spark, "tessera.ops_mart.fact_break", "business_date", window_start(d), d)
        labels = _between(spark, "tessera.ml_features.break_labels", "business_date", lo, hi)
        predicted = [r["predicted_cause"] for r in facts if r.get("predicted_cause")]
        p = prediction_drift([r["label"] for r in labels], predicted)
        if p is not None:
            rows.append(
                {
                    "model_name": model,
                    "model_version": version,
                    "as_of_date": d,
                    "metric": "prediction_psi",
                    "feature": None,
                    "value": p,
                    "alert": p > 0.2,
                }
            )
        known = {
            r["break_id"]: r["label"]
            for r in _between(
                spark, "tessera.ml_features.break_labels", "business_date", window_start(d), d
            )
        }
        pairs = [
            (known[r["break_id"]], r["predicted_cause"])
            for r in facts
            if r.get("predicted_cause") and r["break_id"] in known
        ]
        f1 = rolling_macro_f1(pairs, CLASSES)
        if f1 is not None:
            rows.append(
                {
                    "model_name": model,
                    "model_version": version,
                    "as_of_date": d,
                    "metric": "rolling_macro_f1",
                    "feature": None,
                    "value": f1,
                    "alert": False,
                }
            )
    return rows


def run(spark: SparkSession, d: date) -> list[dict[str, Any]]:
    from mlflow import MlflowClient

    rows: list[dict[str, Any]] = []
    for model, (_, _, param) in SOURCES.items():
        version = resolve(model, None)
        if version is None:
            continue
        run_id = MlflowClient().get_model_version(model, version).run_id
        if run_id is None:  # a version registered without a run has no training window
            continue
        window = MlflowClient().get_run(run_id).data.params.get(param)
        if window:
            rows += monitor_model(spark, model, version, window, d)
    schema = spark.table(OUT).schema
    frame = spark.createDataFrame(
        [tuple(r.get(f.name) for f in schema.fields) for r in rows], schema
    )
    frame.writeTo(OUT).overwrite(func.col("as_of_date") == d)
    return rows


def main() -> None:  # pragma: no cover (needs the live stack and MLflow)
    import argparse

    from spark_jobs.common.incidents import ops_dsn, raise_incident
    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description="model drift and performance (non-blocking)")
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    try:
        rows = run(build_session(Settings(), "ml_monitoring"), args.date)
    except Exception as exc:  # noqa: BLE001 (monitoring never blocks the close)
        print(f"monitoring FAILED SOFT: {exc}")
        return
    for r in rows:
        if r["alert"]:
            raise_incident(
                ops_dsn(),
                dag_id="eod_close",
                business_date=args.date,
                severity="SEV3",
                check_name=f"drift:{r['model_name']}:{r['feature'] or r['metric']}",
                summary=f"{r['model_name']} v{r['model_version']}: {r['metric']} "
                f"{r['feature'] or ''} = {r['value']} > 0.2 over the last {WINDOW_BD} "
                "business days",
            )
    print(f"{args.date}: {len(rows)} metrics, {sum(r['alert'] for r in rows)} alerts")


if __name__ == "__main__":
    main()

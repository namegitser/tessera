"""Batch scoring inside eod_close: prices, breaks, credit (P08 step 19; deep dive §12).

    python -m spark_jobs.ml_score.score --what breaks --date 2026-03-17 [--model-version 3]

Each mode reads the day's feature partition (built as of k(D)), resolves the model alias ONCE and
records the version it got, scores, and writes keyed on (date, entity) so a re-run replaces rows.
A backfill pins the version (--model-version) because "same date, same result" assumes the same
model. Scoring is advisory: any failure raises a SEV2 incident and exits 0, so gate 2 and the NAV
never wait on a model (Tech Doc 18.3; P08 §12 failure behaviour). No champion yet: nothing to
score, said plainly.
"""

import json
import uuid
from datetime import UTC, date, datetime
from typing import Any

import numpy as np
from pyspark.sql import SparkSession
from pyspark.sql import functions as func

from spark_jobs.common.bitemporal import bitemporal_merge
from tessera_features.encode import encode
from tessera_models.break_classifier.explain import contributions, shap_top
from tessera_models.break_classifier.train import CLASSES
from tessera_models.price_anomaly.model import score_day

BREAK_FEATURES = "tessera.ml_features.break_features"
PRICE_FEATURES = "tessera.ml_features.price_anomaly_features"
BORROWER_FEATURES = "tessera.ml_features.borrower_features"
FACT_BREAK = "tessera.ops_mart.fact_break"
PRICE_QUALITY = "tessera.market.price_quality"
CREDIT = "tessera.risk_mart.credit_early_warning"
SEED = 42


def resolve(model: str, pinned: str | None) -> str | None:
    """The version to use: the pin, else what @champion points to now (None if no champion)."""
    if pinned:
        return pinned
    from mlflow import MlflowClient
    from mlflow.exceptions import MlflowException

    try:
        return str(MlflowClient().get_model_version_by_alias(model, "champion").version)
    except MlflowException:
        return None


def _day(spark: SparkSession, table: str, d: date) -> list[dict[str, Any]]:
    return [r.asDict() for r in spark.table(table).where(func.col("as_of_date") == d).collect()]


def score_breaks(spark: SparkSession, d: date, pinned: str | None) -> str:
    rows = _day(spark, BREAK_FEATURES, d)
    version = resolve("break-classifier", pinned)
    if not rows or version is None:
        return f"breaks: nothing scored ({len(rows)} feature rows, champion {version})"
    import mlflow.xgboost

    booster = mlflow.xgboost.load_model(f"models:/break-classifier/{version}")
    version_fs = rows[0]["feature_set_version"]
    x = np.array([encode(r, version_fs) for r in rows], dtype=np.float32)
    contribs, margins = contributions(booster, x)
    proba = np.exp(margins - margins.max(axis=1, keepdims=True))
    proba /= proba.sum(axis=1, keepdims=True)  # softmax of the class margins = softprob
    out = []
    for i, r in enumerate(rows):
        first, second = (int(c) for c in np.argsort(-proba[i])[:2])
        out.append(
            (
                r["break_id"],
                CLASSES[first],
                CLASSES[second],
                float(proba[i, first]),
                float(proba[i, second]),
                json.dumps(shap_top(contribs[i], x[i], version_fs, first)),
                "break-classifier",
                version,
            )
        )
    cols = [
        "break_id",
        "predicted_cause",
        "predicted_cause_2",
        "cause_prob_1",
        "cause_prob_2",
        "shap_top",
        "model_name",
        "model_version",
    ]
    spark.createDataFrame(out, cols).createOrReplaceTempView("scored_breaks")
    spark.sql(f"""
        MERGE INTO {FACT_BREAK} t USING scored_breaks s
        ON t.business_date = DATE '{d}' AND t.break_id = s.break_id
        WHEN MATCHED THEN UPDATE SET
          t.predicted_cause = s.predicted_cause, t.predicted_cause_2 = s.predicted_cause_2,
          t.cause_prob_1 = s.cause_prob_1, t.cause_prob_2 = s.cause_prob_2, t.shap_top = s.shap_top,
          t.model_name = s.model_name, t.model_version = s.model_version,
          t.cause = coalesce(t.cause, s.predicted_cause)
    """)  # rule hints keep priority in `cause`: a proven cause beats a predicted one
    return f"breaks: {len(out)} scored with break-classifier v{version}"


def score_prices(spark: SparkSession, d: date, pinned: str | None, now: datetime) -> str:
    rows = _day(spark, PRICE_FEATURES, d)
    if not rows:
        return "prices: no feature rows"
    version = resolve("price-anomaly", pinned)
    model = None
    if version is not None:
        import mlflow.sklearn

        model = mlflow.sklearn.load_model(f"models:/price-anomaly/{version}")
    verdicts = score_day(rows, seed=SEED, model=model)
    run_id = uuid.uuid4().hex  # a scoring run's identity (lineage), not data
    staged = spark.createDataFrame(
        [
            (
                v.security_id,
                d,
                v.quality_flag,
                ",".join(v.rule_hits) or None,
                v.anomaly_score,
                v.anomaly_rank,
                version or "day-fit",
                now,
                run_id,
            )
            for v in verdicts
        ],
        "security_id string, price_date date, quality_flag string, rule_hits string, "
        "anomaly_score double, anomaly_rank int, model_version string, known_from timestamp, "
        "_ingest_id string",
    )
    counts = bitemporal_merge(
        spark,
        PRICE_QUALITY,
        staged,
        keys=["security_id", "price_date"],
        values=["quality_flag", "rule_hits", "anomaly_rank", "model_version"],
    )
    flagged = sum(v.quality_flag != "OK" for v in verdicts)
    return f"prices: {len(verdicts)} scored ({flagged} flagged), {counts.inserted} new versions"


def score_credit(spark: SparkSession, d: date, pinned: str | None) -> str:
    rows = _day(spark, BORROWER_FEATURES, d)
    version = resolve("credit-early-warning", pinned)
    if not rows or version is None:
        return f"credit: nothing scored ({len(rows)} feature rows, champion {version})"
    import mlflow
    import mlflow.xgboost
    import xgboost as xgb

    from tessera_models.credit_early_warning.calibrate import platt

    uri = f"models:/credit-early-warning/{version}"
    booster = mlflow.xgboost.load_model(uri)
    run = mlflow.MlflowClient().get_run(mlflow.models.get_model_info(uri).run_id)
    a, b = float(run.data.params["platt_a"]), float(run.data.params["platt_b"])
    fs = rows[0]["feature_set_version"]
    x = np.array([encode(r, fs) for r in rows], dtype=np.float32)
    dm = xgb.DMatrix(x)
    p = platt(booster.predict(dm), a, b)
    contrib = booster.predict(dm, pred_contribs=True)
    from tessera_features.encode import feature_names

    names = feature_names(fs)
    out = []
    for i, r in enumerate(rows):
        top = np.argsort(-np.abs(contrib[i, :-1]))[:3]
        drivers = [{"feature": names[j], "shap": round(float(contrib[i, j]), 4)} for j in top]
        out.append(
            {
                "loan_id": r["loan_id"],
                "as_of_date": d,
                "p_breach_2q": float(p[i]),
                "model_version": version,
                "top_drivers": json.dumps(drivers),
            }
        )
    schema = spark.table(CREDIT).schema
    frame = spark.createDataFrame([tuple(o[f.name] for f in schema.fields) for o in out], schema)
    frame.writeTo(CREDIT).overwrite(func.col("as_of_date") == d)
    return f"credit: {len(out)} loans scored with credit-early-warning v{version}"


def run(spark: SparkSession, what: str, d: date, pinned: str | None = None) -> str:
    now = datetime.now(UTC)
    if what == "breaks":
        return score_breaks(spark, d, pinned)
    if what == "prices":
        return score_prices(spark, d, pinned, now)
    return score_credit(spark, d, pinned)


def main() -> None:  # pragma: no cover (needs the live stack and MLflow)
    import argparse

    from spark_jobs.common.incidents import ops_dsn, raise_incident
    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description="advisory batch scoring (never blocks the NAV)")
    parser.add_argument("--what", choices=["prices", "breaks", "credit"], required=True)
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--model-version", default=None, help="pin a version (backfills, audits)")
    args = parser.parse_args()
    try:
        print(
            run(
                build_session(Settings(), f"score_{args.what}"),
                args.what,
                args.date,
                args.model_version,
            )
        )
    except Exception as exc:  # noqa: BLE001 (advisory: any failure becomes an incident, not a red NAV)
        raise_incident(
            ops_dsn(),
            dag_id="eod_close",
            business_date=args.date,
            check_name=f"ml_scoring_failed:{args.what}",
            severity="SEV2",
            summary=f"score_{args.what} failed for {args.date}: {str(exc).splitlines()[0][:250]}",
        )
        print(f"{args.what}: FAILED SOFT ({exc}); SEV2 incident raised, NAV unaffected")


if __name__ == "__main__":
    main()

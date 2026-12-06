"""Data-quality results: one meta.dq_results row per check per run (meta.dq_results.yaml)."""

import json
import uuid
from datetime import UTC, date, datetime
from typing import Any

from pyspark.sql import SparkSession

from spark_jobs.common.run_context import airflow_ids

DQ = "tessera.meta.dq_results"


def write_results(spark: SparkSession, rows: list[dict[str, Any]]) -> None:
    """Append dq rows (one per check), stamped with the Airflow task running this job (P06 §9)."""
    if not rows:
        return
    ids = airflow_ids()
    schema = spark.table(DQ).schema  # full schema: columns a row lacks stay null
    data = [tuple((row | ids).get(f.name) for f in schema.fields) for row in rows]
    spark.createDataFrame(data, schema).writeTo(DQ).append()


def record_check(
    spark: SparkSession,
    business_date: date,
    check_name: str,
    dataset: str,
    failed: list[str],
    severity: str = "WARN",
    family: str = "VALIDITY",
) -> None:
    """PASS if nothing failed, else FAIL with the count and up to 20 sample keys (never rows)."""
    now = datetime.now(UTC)
    values = {
        "dq_result_id": str(uuid.uuid4()),  # a result's identity, not data: random is fine
        "business_date": business_date,
        "check_family": family,
        "check_name": check_name,
        "dataset": dataset,
        "severity": severity,
        "status": "FAIL" if failed else "PASS",
        "unexpected_count": len(failed),
        "unexpected_sample": json.dumps(failed[:20]),
        "started_at": now,
        "finished_at": now,
    }
    write_results(spark, [values])

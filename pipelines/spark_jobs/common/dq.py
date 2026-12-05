"""Data-quality results: one meta.dq_results row per check per run (meta.dq_results.yaml)."""

import json
import uuid
from datetime import UTC, date, datetime

from pyspark.sql import SparkSession

DQ = "tessera.meta.dq_results"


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
    schema = spark.table(DQ).schema  # full schema: the Airflow columns stay null until P06
    spark.createDataFrame([tuple(values.get(f.name) for f in schema.fields)], schema).writeTo(
        DQ
    ).append()

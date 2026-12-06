"""meta.job_runs writer (P06 "Tables"; contract meta.job_runs.yaml): one row per job run.

Besides timings and status it records the Iceberg snapshot each input table was at and each
output table reached: physical lineage ("this gate read positions_eod snapshot 8412...").
"""

import json
import uuid
from collections.abc import Sequence
from datetime import UTC, date, datetime
from typing import Any

from pyspark.sql import SparkSession

from spark_jobs.common.run_context import airflow_ids

JOB_RUNS = "tessera.meta.job_runs"


def current_snapshot(spark: SparkSession, table: str) -> int | None:
    """The table's current snapshot id; None for a table never written (or not there at all)."""
    try:
        rows = spark.sql(
            f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1"  # noqa: S608 (table names come from code, not users)
        ).collect()
    except Exception:  # noqa: BLE001 (a missing table has no snapshot; lineage must not fail jobs)
        return None
    return int(rows[0].snapshot_id) if rows else None


def record_run(
    spark: SparkSession,
    job_name: str,
    business_date: date,
    started: datetime,
    status: str,
    inputs: Sequence[str] = (),
    outputs: Sequence[str] = (),
    error: str | None = None,
) -> None:
    """Append this run's row (inputs/outputs as JSON maps table -> snapshot id)."""
    ended = datetime.now(UTC)
    values: dict[str, Any] = {
        "run_id": str(uuid.uuid4()),
        "job_name": job_name,
        "business_date": business_date,
        "status": status,
        "started_at": started,
        "ended_at": ended,
        "duration_s": (ended - started).total_seconds(),
        "spark_app_id": spark.sparkContext.applicationId,
        "input_snapshot_ids": json.dumps({t: current_snapshot(spark, t) for t in inputs}),
        "output_snapshot_ids": json.dumps({t: current_snapshot(spark, t) for t in outputs}),
        "error": error,
    }
    # Airflow's task identity; run_id stays this run's own id (the manifest's job_run_id points at
    # it), so Airflow's dag-run id is not copied here (meta.dq_results carries it).
    ids = airflow_ids()
    values |= {k: ids[k] for k in ("dag_id", "task_id", "try_number")}
    # The full table schema: columns this writer does not know stay null (Iceberg needs them all).
    schema = spark.table(JOB_RUNS).schema
    row = spark.createDataFrame([tuple(values.get(f.name) for f in schema.fields)], schema)
    row.writeTo(JOB_RUNS).append()  # each run is a new fact: nothing to dedupe

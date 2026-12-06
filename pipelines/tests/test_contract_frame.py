"""Spec for the runtime half of the contract validator (P06 deep dive §10: the PUBLISH gate checks
a gold slice against its contract before anyone signs it off). Written first."""

from typing import Any

from pyspark.sql import SparkSession

from spark_jobs.common.contracts import frame_problems

CONTRACT: dict[str, Any] = {
    "table": "tessera.x.nav",
    "layer": "gold",
    "schema_version": 1,
    "columns": [
        {"name": "fund_id", "type": "string", "nullable": False},
        {"name": "nav_status", "type": "string", "nullable": False,
         "allowed": ["DRAFT", "SIGNED_OFF"]},
        {"name": "nav", "type": "decimal(38,10)"},
    ],
}  # fmt: skip


def test_matching_slice_has_no_problems(spark: SparkSession) -> None:
    df = spark.sql("SELECT 'TSR' AS fund_id, 'DRAFT' AS nav_status, CAST(1 AS DECIMAL(38,10)) nav")
    assert frame_problems(df, CONTRACT) == []


def test_every_kind_of_drift_is_reported(spark: SparkSession) -> None:
    df = spark.sql(
        "SELECT CAST(NULL AS STRING) AS fund_id, 'PUBLISHED' AS nav_status, "
        "CAST(1 AS DOUBLE) AS nav, 1 AS extra"
    )
    problems = " | ".join(frame_problems(df, CONTRACT))
    assert "column nav: type double, contract says decimal(38,10)" in problems
    assert "unexpected column extra" in problems
    assert "fund_id: 1 null(s) in a NOT NULL column" in problems
    assert "nav_status: 1 value(s) outside allowed" in problems and "PUBLISHED" in problems


def test_missing_column_is_reported(spark: SparkSession) -> None:
    df = spark.sql("SELECT 'TSR' AS fund_id, CAST(1 AS DECIMAL(38,10)) AS nav")
    assert frame_problems(df, CONTRACT) == ["missing column nav_status"]

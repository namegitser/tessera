"""P06: the sensors' yes/no checks and the published-date guard."""

from datetime import UTC, date, datetime
from decimal import Decimal

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructField

from spark_jobs.ops.status import missing_sources, nav_signed_off, refuse_if_published

D = date(2026, 3, 16)


def _manifest(spark: SparkSession, source: str, status: str) -> None:
    schema = spark.table("tessera.meta.ingestion_manifest").schema
    row = (f"id-{source}-{status}", source, f"landing/{source}", "c", 1, 1,
           datetime(2026, 3, 16, 12, tzinfo=UTC), D, status, 1, None, "r")  # fmt: skip
    spark.createDataFrame([row], schema).writeTo("tessera.meta.ingestion_manifest").append()


def _nav(spark: SparkSession, version: int, status: str) -> None:
    schema = spark.table("tessera.accounting.nav").schema
    values = {"business_date": D, "fund_id": "F", "share_class_id": "A", "nav_version": version,
              "nav": Decimal(1), "nav_status": status}  # fmt: skip
    filler = {"string": "x", "int": 0, "bigint": 0, "boolean": False, "date": D,
              "timestamp": datetime(2026, 3, 17, tzinfo=UTC)}  # fmt: skip

    def value(f: StructField) -> object:  # fills required columns this spec ignores
        v = values.get(f.name)
        if v is None and not f.nullable:
            kind = f.dataType.simpleString()
            v = Decimal(0) if kind.startswith("decimal") else filler[kind]
        return v

    row = tuple(value(f) for f in schema.fields)
    spark.createDataFrame([row], schema).writeTo("tessera.accounting.nav").append()


def test_manifest_loaded_needs_every_source(spark: SparkSession, tables: list[str]) -> None:
    _manifest(spark, "yfinance.us_eod", "VALIDATED")
    _manifest(spark, "nse.bhavcopy", "FAILED")
    assert missing_sources(spark, D, ["yfinance.us_eod", "nse.bhavcopy"]) == ["nse.bhavcopy"]
    _manifest(spark, "nse.bhavcopy", "LOADED")
    assert missing_sources(spark, D, ["yfinance.us_eod", "nse.bhavcopy"]) == []


def test_signed_off_uses_the_latest_version_and_guards_normal_runs(
    spark: SparkSession, tables: list[str]
) -> None:
    assert nav_signed_off(spark, D) is False
    refuse_if_published(spark, D, "NORMAL")  # nothing published yet: allowed
    _nav(spark, 1, "SIGNED_OFF")
    assert nav_signed_off(spark, D) is True
    with pytest.raises(SystemExit) as refused:
        refuse_if_published(spark, D, "NORMAL")
    assert refused.value.code == 2  # data failure: the orchestrator does not retry
    refuse_if_published(spark, D, "RESTATEMENT")  # the restatement path may write
    _nav(spark, 2, "DRAFT")  # a reissue in progress: the current version is not signed off
    assert nav_signed_off(spark, D) is False

"""Spec for the generic bronze loader (P02 step 1; deep dive §2-§3). Written first."""

from datetime import UTC, date, datetime

from pyspark.sql import SparkSession

from spark_jobs.common.contracts import load_source_contract
from spark_jobs.ingest.load_bronze import load_landed_file
from tests_paths import FIXTURES, SOURCES

DAY = date(2026, 3, 16)
RECEIVED = datetime(2026, 3, 17, 0, 30, tzinfo=UTC)  # SOFR for D is published on D+1
SOFR = load_source_contract(SOURCES / "fred.sofr.yaml")
RAW = (FIXTURES / "fred_sofr_2026-03-16.json").read_bytes()
KEY = "landing/fred.sofr/2026-03-16/observations.json"


def _load(spark: SparkSession, raw: bytes = RAW, day: date = DAY, run: str = "run-1"):  # type: ignore[no-untyped-def]
    return load_landed_file(spark, SOFR, raw, KEY, day, RECEIVED, run)


def _manifest(spark: SparkSession) -> list[tuple[str, str, str | None]]:
    rows = spark.sql(
        "SELECT status, CAST(business_date AS STRING) d, error "
        "FROM tessera.meta.ingestion_manifest ORDER BY status"
    ).collect()
    return [(r.status, r.d, r.error) for r in rows]


def test_manifest_skips_duplicate_checksum(spark: SparkSession, tables: list[str]) -> None:
    first = _load(spark)
    second = _load(spark, run="run-2")  # the same bytes again, same business date

    assert first.status == "VALIDATED"
    assert second.status == "SKIPPED_DUPLICATE"
    assert second.ingest_id != first.ingest_id  # the skip is its own audit row
    assert [(s, d) for s, d, _ in _manifest(spark)] == [
        ("SKIPPED_DUPLICATE", "2026-03-16"),
        ("VALIDATED", "2026-03-16"),
    ]
    _load(spark, run="run-3")  # re-running the re-run changes nothing
    assert len(_manifest(spark)) == 2


def test_same_bytes_for_another_date_are_flagged_stale(
    spark: SparkSession, tables: list[str]
) -> None:
    _load(spark)
    stale = _load(spark, day=date(2026, 3, 17), run="run-2")  # vendor re-sent yesterday's file

    assert stale.status == "SKIPPED_DUPLICATE"
    skip = next(m for m in _manifest(spark) if m[0] == "SKIPPED_DUPLICATE")
    assert skip[1] == "2026-03-17" and "2026-03-16" in (skip[2] or "")  # says which date it repeats


def test_bronze_load_is_idempotent(spark: SparkSession, tables: list[str]) -> None:
    first = _load(spark)
    before = spark.table("tessera.bronze.vendor_rates").count()
    _load(spark, run="run-2")

    assert before == 1 and first.row_count == 1
    assert spark.table("tessera.bronze.vendor_rates").count() == before  # nothing appended twice
    row = spark.table("tessera.bronze.vendor_rates").collect()[0]
    assert (row.series_id, row.date, row.value) == (
        "SOFR",
        "2026-03-16",
        "4.30",
    )  # strings, as sent
    assert row._ingest_id == first.ingest_id and row._source == "fred.sofr"
    assert row._ingest_date == date(2026, 3, 17)  # UTC date of _received_at (decision #68)


def test_fred_dot_is_preserved_in_bronze(spark: SparkSession, tables: list[str]) -> None:
    raw = (FIXTURES / "fred_sofr_2026-01-19.json").read_bytes()
    result = load_landed_file(
        spark,
        SOFR,
        raw,
        "landing/fred.sofr/2026-01-19/observations.json",
        date(2026, 1, 19),
        RECEIVED,
        "run-1",
    )

    assert result.status == "VALIDATED"  # "." is a legal FRED value: no observation that day
    assert spark.table("tessera.bronze.vendor_rates").collect()[0].value == "."


def test_a_crash_between_bronze_and_manifest_never_duplicates(
    spark: SparkSession, tables: list[str]
) -> None:
    # The job wrote bronze, then died before marking the manifest LOADED: the re-run must not
    # append the file again (Iceberg commits are per table, so this gap really exists).
    first = _load(spark)
    spark.sql(
        "UPDATE tessera.meta.ingestion_manifest SET status = 'RECEIVED' "
        f"WHERE ingest_id = '{first.ingest_id}'"
    )

    again = _load(spark, run="run-2")

    assert again.status == "VALIDATED" and again.ingest_id == first.ingest_id
    assert spark.table("tessera.bronze.vendor_rates").count() == 1  # the insert-only MERGE matched


def test_a_run_is_recorded_in_job_runs(spark: SparkSession, tables: list[str]) -> None:
    from spark_jobs.ingest.load_bronze import _record_run

    _record_run(spark, "run-1", "load_bronze:fred.sofr", DAY, RECEIVED, "SUCCESS")

    row = spark.table("tessera.meta.job_runs").collect()[0]
    assert (row.run_id, row.job_name, row.status, row.business_date) == (
        "run-1",
        "load_bronze:fred.sofr",
        "SUCCESS",
        DAY,
    )
    assert row.dag_id is None  # Airflow columns stay empty until P06 fills them

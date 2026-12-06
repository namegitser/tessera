"""P05 step 9 (custodian half): fixed-width statement -> bronze, with layout and control checks."""

from datetime import UTC, date, datetime

from pyspark.sql import SparkSession

from extractors.common.landing import checksum
from spark_jobs.ingest.load_bronze import LandedFile
from spark_jobs.ingest.load_custodian_bronze import LAYOUT, check_statement, load_statement

D = date(2026, 3, 16)
GOLDEN = [
    "HCUST-BHARAT 20260316001",
    "DTSRINEQ00001INE000000C01+00000000020000000000000010100000INR20260316",
    "CTSRINEQ00001INR+0000001250000000020260316",
    "T000000002+00000000020000000",
]


def _raw(lines: list[str]) -> bytes:
    return ("\n".join(lines) + "\n").encode("ascii")


def test_golden_statement_is_valid_and_keeps_raw_slices() -> None:
    checked = check_statement(_raw(GOLDEN), LAYOUT, D)
    assert checked.status == "VALIDATED", checked.error
    assert checked.rows is not None
    assert [r[3] for r in checked.rows] == ["H", "D", "C", "T"]
    line_no, raw_line, kind, _, fields = checked.rows[1]
    assert (line_no, raw_line, kind) == (2, GOLDEN[1], "STATEMENT")
    assert fields["quantity"] == "+00000000020000000"  # bronze keeps text; silver types it
    assert fields["isin"] == "INE000000C01"


def test_deleted_holding_line_is_quarantined_by_the_trailer() -> None:
    checked = check_statement(_raw([GOLDEN[0], GOLDEN[2], GOLDEN[3]]), LAYOUT, D)
    assert checked.status == "QUARANTINED"
    assert checked.error is not None and "record_count" in checked.error
    assert checked.rows is not None  # the raw lines still go to bronze as evidence


def test_missing_trailer_is_quarantined() -> None:
    assert check_statement(_raw(GOLDEN[:3]), LAYOUT, D).status == "QUARANTINED"


def test_statement_for_another_date_is_quarantined() -> None:
    lines = [GOLDEN[0].replace("20260316", "20260313"), *GOLDEN[1:]]
    assert check_statement(_raw(lines), LAYOUT, D).status == "QUARANTINED"


def test_new_layout_version_is_rejected_unparsed() -> None:
    checked = check_statement(_raw([GOLDEN[0][:-3] + "002", *GOLDEN[1:]]), LAYOUT, D)
    assert (checked.status, checked.rows) == ("REJECTED_SCHEMA", None)


def test_wrong_line_length_or_unknown_record_is_rejected() -> None:
    longer = check_statement(_raw([GOLDEN[0], GOLDEN[1] + "X", *GOLDEN[2:]]), LAYOUT, D)
    unknown = check_statement(_raw([*GOLDEN[:3], "X" * 10, GOLDEN[3]]), LAYOUT, D)
    assert longer.status == unknown.status == "REJECTED_SCHEMA"


def _landed(raw: bytes) -> LandedFile:
    return LandedFile(
        "landing/cust_bharat/2026-03-16/CUST_BHARAT_20260316.txt",
        checksum(raw),
        len(raw),
        D,
        datetime(2026, 3, 16, 16, 0, tzinfo=UTC),
    )


def test_load_is_idempotent_and_quarantine_still_lands_bronze(
    spark: SparkSession, tables: list[str]
) -> None:
    raw = _raw(GOLDEN)
    first = load_statement(spark, raw, _landed(raw), "run-1")
    again = load_statement(spark, raw, _landed(raw), "run-2")
    assert (first.status, first.row_count) == ("VALIDATED", 4)
    assert (again.status, again.row_count) == ("VALIDATED", 4)
    assert spark.table("tessera.bronze.custodian_statements").count() == 4
    assert spark.table("tessera.meta.ingestion_manifest").count() == 1

    bad = _raw([GOLDEN[0], GOLDEN[2], GOLDEN[3]])
    assert load_statement(spark, bad, _landed(bad), "run-3").status == "QUARANTINED"
    assert spark.table("tessera.bronze.custodian_statements").count() == 7

    drifted = _raw([GOLDEN[0][:-3] + "002", *GOLDEN[1:]])
    assert load_statement(spark, drifted, _landed(drifted), "run-4").status == "REJECTED_SCHEMA"
    assert spark.table("tessera.bronze.custodian_statements").count() == 7

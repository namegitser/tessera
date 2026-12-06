"""P05 step 10 (custodian half): bronze statement -> recon.pb_positions / recon.pb_cash."""

from datetime import UTC, date, datetime
from decimal import Decimal

from pyspark.sql import SparkSession

from extractors.common.landing import checksum
from spark_jobs.conform.recon_external import (
    ACCOUNTS,
    conform_custodian,
    custodian_cash,
    custodian_positions,
)
from spark_jobs.ingest.load_bronze import LandedFile
from spark_jobs.ingest.load_custodian_bronze import load_statement

D = date(2026, 3, 16)
H = "HCUST-BHARAT 20260316001"
D_GOLDEN = "DTSRINEQ00001INE000000C01+00000000020000000000000010100000INR20260316"
C_GOLDEN = "CTSRINEQ00001INR+0000001250000000020260316"
T_GOLDEN = "T000000002+00000000020000000"


def _fields(line: str) -> dict[str, str]:
    from spark_jobs.ingest.load_custodian_bronze import LAYOUT
    from tessera_core.fixed_width import slice_fields

    return slice_fields(line, LAYOUT.records[line[0]])


def test_holding_is_typed_signed_and_mapped() -> None:
    [p] = custodian_positions([_fields(D_GOLDEN)], ACCOUNTS, {"INE000000C01": "SEC-C"})
    assert (p.counterparty_id, p.account_id, p.book_id) == (
        "CUST-BHARAT",
        "TSRINEQ00001",
        "TSR-INEQ",
    )
    assert (p.ext_id_type, p.ext_id_value, p.security_id) == ("ISIN", "INE000000C01", "SEC-C")
    assert p.quantity == Decimal("2000.0000")
    assert p.price == Decimal("1010.0000")
    assert p.market_value == Decimal("2020000.00000000")
    assert p.currency == "INR"


def test_unknown_isin_stays_as_an_unmapped_row() -> None:
    [p] = custodian_positions([_fields(D_GOLDEN)], ACCOUNTS, {})
    assert p.security_id is None and p.quantity == Decimal("2000.0000")


def test_lots_of_one_security_are_aggregated() -> None:
    short = D_GOLDEN.replace("+00000000020000000", "-00000000005000000")
    [p] = custodian_positions([_fields(D_GOLDEN), _fields(short)], ACCOUNTS, {"INE000000C01": "S"})
    assert p.quantity == Decimal("1500.0000")
    assert p.market_value == Decimal("1515000.00000000")


def test_cash_balance_is_typed() -> None:
    [c] = custodian_cash([_fields(C_GOLDEN)], ACCOUNTS)
    assert (c.record_type, c.movement_type, c.reference) == ("BAL", "CLOSING", "")
    assert c.amount == Decimal("1250000.0000")
    assert c.value_date == D


def _seed_xref(spark: SparkSession) -> None:
    spark.sql(
        "INSERT INTO tessera.reference.security_xref VALUES "
        "('ISIN', 'INE000000C01', '', 'SEC-C', DATE'2020-01-01', NULL, 'spec')"
    )


def test_conform_writes_current_versions_once(spark: SparkSession, tables: list[str]) -> None:
    _seed_xref(spark)
    raw = ("\n".join([H, D_GOLDEN, C_GOLDEN, T_GOLDEN]) + "\n").encode("ascii")
    landed = LandedFile(
        "landing/cust_bharat/2026-03-16/CUST_BHARAT_20260316.txt",
        checksum(raw),
        len(raw),
        D,
        datetime(2026, 3, 16, 16, 0, tzinfo=UTC),
    )
    assert load_statement(spark, raw, landed, "r1").status == "VALIDATED"
    first = conform_custodian(spark, D)
    assert (first.positions.inserted, first.cash.inserted) == (1, 1)
    [row] = spark.table("tessera.recon.pb_positions").collect()
    assert (row.security_id, row.book_id, row.quantity) == (
        "SEC-C",
        "TSR-INEQ",
        Decimal("2000.0000000000"),
    )
    assert row.is_current
    assert row.known_from.astimezone(UTC) == datetime(2026, 3, 16, 16, 0, tzinfo=UTC)  # local naive
    again = conform_custodian(spark, D)
    assert (again.positions.inserted, again.cash.inserted) == (0, 0)


def test_quarantined_statement_never_reaches_silver(spark: SparkSession, tables: list[str]) -> None:
    raw = ("\n".join([H, C_GOLDEN, T_GOLDEN]) + "\n").encode("ascii")  # holding line lost
    landed = LandedFile(
        "landing/cust_bharat/2026-03-16/x.txt",
        checksum(raw),
        len(raw),
        D,
        datetime(2026, 3, 16, tzinfo=UTC),
    )
    assert load_statement(spark, raw, landed, "r1").status == "QUARANTINED"
    counts = conform_custodian(spark, D)
    assert (counts.positions.inserted, counts.cash.inserted) == (0, 0)
    assert spark.table("tessera.recon.pb_positions").count() == 0

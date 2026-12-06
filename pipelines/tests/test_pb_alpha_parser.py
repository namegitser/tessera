"""Specs for the HAND-BUILT PB-ALPHA parser (decision #30; P05 steps 9, 10, 12).

Strict xfail until the owner implements load_pb_bronze.load_pb_file and
recon_pb_alpha.conform_pb_alpha: while the stubs raise NotImplementedError these xfail; once your
code passes a spec it XPASSes, which strict mode reports as a failure. Then delete `pytestmark`.
A spec that fails with an assertion error (not NotImplementedError) is a real bug in the parser.
"""

from datetime import UTC, date, datetime
from decimal import Decimal

import pytest
from pyspark.sql import SparkSession

from extractors.common.landing import checksum
from spark_jobs.conform.recon_pb_alpha import conform_pb_alpha
from spark_jobs.ingest.load_bronze import LandedFile
from spark_jobs.ingest.load_pb_bronze import load_pb_file

pytestmark = pytest.mark.xfail(
    strict=True, raises=NotImplementedError, reason="hand-built PB-ALPHA parser (owner)"
)

D = date(2026, 3, 16)
POS_HEADER = (
    "account_id,as_of_date,id_type,id_value,ticker,quantity,long_short,price,price_ccy,market_value"
)
POS = [
    POS_HEADER,
    "PBA-TSR-USLS,2026-03-16,CUSIP,STOCKA001,STKA,1000,L,115.00,USD,115000.00",
    "PBA-TSR-USLS,2026-03-16,CUSIP,STOCKB001,STKB,500,S,23.50,USD,-11750.00",
]
CASH = [
    "account_id,as_of_date,record_type,currency,amount,value_date,movement_type,reference",
    "PBA-TSR-USLS,2026-03-16,BAL,USD,1000000.00,2026-03-16,CLOSING,",
]


def _file(name: str, lines: list[str]) -> tuple[bytes, LandedFile]:
    raw = ("\n".join(lines) + "\n").encode("ascii")
    key = f"landing/pb_alpha/2026-03-16/{name}"
    return raw, LandedFile(
        key, checksum(raw), len(raw), D, datetime(2026, 3, 16, 22, 0, tzinfo=UTC)
    )


def _load(spark: SparkSession, name: str, lines: list[str]) -> str:
    raw, landed = _file(name, lines)
    return load_pb_file(spark, raw, landed, "spec").status


def test_golden_files_land_line_by_line(spark: SparkSession, tables: list[str]) -> None:
    assert _load(spark, "PB_ALPHA_POS_20260316.csv", POS) == "VALIDATED"
    assert _load(spark, "PB_ALPHA_CASH_20260316.csv", CASH) == "VALIDATED"
    bronze = spark.table("tessera.bronze.pb_statements").where("fields IS NOT NULL")
    assert bronze.where("file_kind = 'POS'").count() == 2  # step 9 verify
    assert bronze.where("file_kind = 'CASH' AND record_type = 'BAL'").count() == 1
    [b] = bronze.where("_line_no = 3 AND file_kind = 'POS'").collect()
    assert b.fields["quantity"] == "500" and b.fields["long_short"] == "S"  # raw strings
    assert b._raw_line == POS[2]


def test_rerun_inserts_nothing(spark: SparkSession, tables: list[str]) -> None:
    for _ in range(2):
        assert _load(spark, "PB_ALPHA_POS_20260316.csv", POS) == "VALIDATED"
    assert spark.table("tessera.bronze.pb_statements").count() == 3
    assert spark.table("tessera.meta.ingestion_manifest").count() == 1


def test_renamed_column_is_rejected_unparsed(spark: SparkSession, tables: list[str]) -> None:
    renamed = [POS_HEADER.replace("quantity", "qty"), *POS[1:]]
    raw, landed = _file("PB_ALPHA_POS_20260316.csv", renamed)
    result = load_pb_file(spark, raw, landed, "spec")
    assert result.status == "REJECTED_SCHEMA"
    [m] = spark.table("tessera.meta.ingestion_manifest").collect()
    assert m.status == "REJECTED_SCHEMA" and "qty" in (m.error or "")  # the rename hint
    assert spark.table("tessera.bronze.pb_statements").count() == 0


def test_added_column_still_loads(spark: SparkSession, tables: list[str]) -> None:
    added = [POS_HEADER + ",accrued_interest", *(line + ",0.00" for line in POS[1:])]
    assert _load(spark, "PB_ALPHA_POS_20260316.csv", added) == "VALIDATED"


def _seed_xref(spark: SparkSession) -> None:
    spark.sql(
        "INSERT INTO tessera.reference.security_xref VALUES "
        "('CUSIP', 'STOCKA001', '', 'SEC-A', DATE'2020-01-01', NULL, 'spec'), "
        "('CUSIP', 'STOCKB001', '', 'SEC-B', DATE'2020-01-01', NULL, 'spec')"
    )


def test_silver_positions_are_signed_mapped_and_unmapped_kept(
    spark: SparkSession, tables: list[str]
) -> None:
    _seed_xref(spark)
    unknown = "PBA-TSR-USLS,2026-03-16,CUSIP,NOSUCH001,NOPE,10,L,1.00,USD,10.00"
    assert _load(spark, "PB_ALPHA_POS_20260316.csv", [*POS, unknown]) == "VALIDATED"
    assert _load(spark, "PB_ALPHA_CASH_20260316.csv", CASH) == "VALIDATED"
    counts = conform_pb_alpha(spark, D)
    assert counts.positions.inserted == 3
    rows = {r.ext_id_value: r for r in spark.table("tessera.recon.pb_positions").collect()}
    assert rows["STOCKB001"].quantity == Decimal("-500")  # step 10 verify: signed
    assert rows["STOCKB001"].market_value == Decimal("-11750.00")
    assert (rows["STOCKB001"].security_id, rows["STOCKB001"].book_id) == ("SEC-B", "TSR-USLS")
    assert rows["NOSUCH001"].security_id is None  # UNMAPPED, not dropped
    [cash] = spark.table("tessera.recon.pb_cash").collect()
    assert (cash.record_type, cash.amount) == ("BAL", Decimal("1000000.00"))
    assert conform_pb_alpha(spark, D).positions.inserted == 0  # re-run


def test_schema_drift_end_to_end_creates_no_silver_rows(
    spark: SparkSession, tables: list[str]
) -> None:
    # Step 12: a forced RENAME drift -> REJECTED_SCHEMA and zero recon.pb_positions rows (so no
    # fabricated breaks for PB-ALPHA that day). The incident is raised by the loader's caller.
    _seed_xref(spark)
    renamed = [POS_HEADER.replace("quantity", "qty"), *POS[1:]]
    assert _load(spark, "PB_ALPHA_POS_20260316.csv", renamed) == "REJECTED_SCHEMA"
    conform_pb_alpha(spark, D)
    assert spark.table("tessera.recon.pb_positions").count() == 0

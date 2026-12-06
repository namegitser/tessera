"""CUST-BHARAT fixed-width statement -> bronze.custodian_statements (P05 step 9; deep dive §3).

    make custodian-bronze D=2026-03-16     # loads the statements sftp_fetch registered (RECEIVED)

Checks, in order (the first failure decides):
  1. Layout (REJECTED_SCHEMA, nothing loaded): ASCII, every line a known record type of the exact
     spec length, and the H record's layout_version equal to the contract's version. A new layout
     needs a new contract (cust_bharat_statement.v2.yaml) and a re-run; landing keeps the bytes.
  2. Shape (QUARANTINED): one H first, one T last, statement date = the business date.
  3. Control totals (QUARANTINED): T record_count = number of D + C records, and
     T quantity_hash_total = sum of the D quantities, both exact Decimal. A mismatch means a
     truncated or corrupted file: its lines land in bronze as evidence, nothing reaches silver.
This is the agent-built comparison task for the hand-built PB-ALPHA parser (decision #30).
"""

from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, MapType, StringType, StructField, StructType

from spark_jobs.ingest.file_bronze import Checked, load_checked_file
from spark_jobs.ingest.load_bronze import LandedFile, LoadResult
from tessera_core.fixed_width import Layout, LayoutError, implied_decimal, load_layout, slice_fields

SOURCE = "cust_bharat"
TABLE = "tessera.bronze.custodian_statements"
LAYOUT = load_layout(
    Path(__file__).resolve().parents[3] / "contracts" / "files" / "cust_bharat_statement.v1.yaml"
)
SCHEMA = StructType(
    [
        StructField("_line_no", IntegerType(), False),
        StructField("_raw_line", StringType(), False),
        StructField("file_kind", StringType(), False),
        StructField("record_type", StringType(), False),
        StructField("fields", MapType(StringType(), StringType()), False),
    ]
)


def check_statement(raw: bytes, layout: Layout, business_date: date) -> Checked:
    """Slice every line by the layout and verify shape and control totals (see module doc)."""
    try:
        lines = raw.decode("ascii").splitlines()
    except UnicodeDecodeError as e:
        return Checked("REJECTED_SCHEMA", None, f"not ASCII: {e}")
    rows: list[tuple[Any, ...]] = []
    for n, line in enumerate(lines, start=1):
        spec = layout.records.get(line[:1])
        if spec is None:
            return Checked("REJECTED_SCHEMA", None, f"line {n}: unknown record type {line[:1]!r}")
        try:
            fields = slice_fields(line, spec)
        except LayoutError as e:
            return Checked("REJECTED_SCHEMA", None, f"line {n}: {e}")
        rows.append((n, line, "STATEMENT", spec.record_type, fields))
    if rows and rows[0][3] == "H" and rows[0][4]["layout_version"] != f"{layout.version:03d}":
        version = rows[0][4]["layout_version"]
        return Checked("REJECTED_SCHEMA", None, f"layout_version {version} != {layout.version:03d}")
    problem = _shape_or_controls_problem(rows, layout, business_date)
    return Checked("QUARANTINED" if problem else "VALIDATED", rows, problem)


def _shape_or_controls_problem(
    rows: list[tuple[Any, ...]], layout: Layout, business_date: date
) -> str | None:
    types = [r[3] for r in rows]
    if not types or types[0] != "H" or types[-1] != "T" or types.count("H") + types.count("T") != 2:
        return "statement must have one H record first and one T record last (truncated?)"
    if rows[0][4]["business_date"] != business_date.strftime("%Y%m%d"):
        return f"statement date {rows[0][4]['business_date']} != business date {business_date}"
    trailer, controls = rows[-1][4], layout.records["T"].controls
    count = sum(1 for t in types if t in controls["record_count_of"])
    if int(trailer["record_count"]) != count:
        return f"trailer record_count {int(trailer['record_count'])} != {count} records"
    total_spec = controls["hash_total"]
    of_spec = next(
        f for f in layout.records[total_spec["of"]].fields if f.name == total_spec["field"]
    )
    t_spec = next(f for f in layout.records["T"].fields if f.name == "quantity_hash_total")
    try:
        total = sum(
            (
                implied_decimal(r[4][of_spec.name], of_spec.implied_decimals, of_spec.signed)
                for r in rows
                if r[3] == total_spec["of"]
            ),
            Decimal(0),
        )
        expected = implied_decimal(
            trailer["quantity_hash_total"], t_spec.implied_decimals, t_spec.signed
        )
    except LayoutError as e:  # a non-numeric amount: corruption, not a layout change
        return str(e)
    if total != expected:
        return f"trailer quantity_hash_total {expected} != sum of quantities {total}"
    return None


def load_statement(
    spark: SparkSession, raw: bytes, landed: LandedFile, job_run_id: str
) -> LoadResult:
    return load_checked_file(
        spark,
        SOURCE,
        TABLE,
        SCHEMA,
        ("_line_no",),
        landed,
        LAYOUT.version,
        lambda: check_statement(raw, LAYOUT, landed.business_date),
        job_run_id,
    )


def main() -> None:
    """Load every statement sftp_fetch registered as RECEIVED for --date; raise incidents."""
    import argparse

    from spark_jobs.ingest.sftp_fetch import load_received

    parser = argparse.ArgumentParser(description="CUST-BHARAT statements -> bronze")
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    load_received(SOURCE, args.date, ".txt", "custodian_bronze", load_statement)


if __name__ == "__main__":
    main()

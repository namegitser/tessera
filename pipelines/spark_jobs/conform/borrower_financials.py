"""bronze.borrower_financials -> credit.borrower_financials with RECOMPUTED ratios (P05 step 11).

    make borrower-financials Q=2026Q1

Never trust arithmetic you received (deep dive §4): leverage, interest cover and headroom are
recomputed from the reported components with Decimal and compared with the borrower's own
compliance sheet at the precision it reported (the cell's number format: 0.00 -> 2 dp, because an
Excel number 4.50 comes back from openpyxl as 4.5). Any difference sets calc_mismatch for review.

    leverage       = total_debt / ebitda_ltm               (None when EBITDA <= 0)
    interest_cover = ebitda_ltm / interest_expense         (None when interest is 0)
    headroom_pct   = (leverage_limit - leverage) / limit   (from the UNROUNDED leverage)
Stored at scale 10, ROUND_HALF_EVEN. Only files whose manifest status is VALIDATED are read.
"""

import re
from dataclasses import dataclass
from datetime import date
from decimal import ROUND_HALF_EVEN, ROUND_HALF_UP, Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as func
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from spark_jobs.common.bitemporal import MergeCounts, bitemporal_merge
from spark_jobs.ingest.load_borrower_bronze import CONTRACT, SOURCE, TABLE, Cell, labelled_cells

TARGET = "tessera.credit.borrower_financials"
SCALE = Decimal("1E-10")
NAME = re.compile(r"BORROWER_(?P<loan>.+)_(?P<quarter>\d{4}Q[1-4])\.xlsx$")
VALUES = [
    "borrower_id",
    "currency",
    "revenue",
    "ebitda_ltm",
    "interest_expense",
    "total_debt",
    "cash",
    "leverage",
    "interest_cover",
    "reported_leverage",
    "reported_interest_cover",
    "leverage_limit",
    "interest_cover_limit",
    "headroom_pct",
    "calc_mismatch",
]


@dataclass(frozen=True)
class Ratios:
    leverage: Decimal | None
    interest_cover: Decimal | None
    headroom_pct: Decimal | None
    leverage_exact: Decimal | None  # unrounded, for the comparison with the reported value
    interest_cover_exact: Decimal | None


def ratios(debt: Decimal, ebitda: Decimal, interest: Decimal, limit: Decimal) -> Ratios:
    lev = debt / ebitda if ebitda > 0 else None
    cover = ebitda / interest if interest != 0 else None
    headroom = (limit - lev) / limit if lev is not None and limit != 0 else None

    def q(v: Decimal | None) -> Decimal | None:
        return None if v is None else v.quantize(SCALE, rounding=ROUND_HALF_EVEN)

    return Ratios(q(lev), q(cover), q(headroom), lev, cover)


def reported_places(number_format: str | None, raw: str) -> int:
    """Decimal places the borrower reported: from '0.00'-style formats, else from the text."""
    match = re.search(r"\.(0+)", number_format or "")
    if match:
        return len(match.group(1))
    return max(0, -int(Decimal(raw).as_tuple().exponent))


def differs(exact: Decimal | None, reported: Cell) -> bool:
    """True if the recomputed ratio, rounded like the borrower rounds (half up), is not theirs."""
    if exact is None:
        return True  # they reported a ratio that cannot be computed
    places = reported_places(reported[6], reported[4])
    return exact.quantize(Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP) != Decimal(
        reported[4]
    )


def financial_row(cells: list[Cell], file_name: str) -> dict[str, object]:
    """One workbook's cells -> the credit.borrower_financials values (raises on a broken file)."""
    found, problems = labelled_cells(cells, CONTRACT)
    if problems:
        raise ValueError(f"{file_name}: {problems}")  # loader marks such files FAILED: unreachable
    match = NAME.search(file_name)
    if match is None:
        raise ValueError(f"unexpected workbook name {file_name}")
    v = {name: Decimal(cell[4]) for name, cell in found.items()}
    r = ratios(v["total_debt"], v["ebitda_ltm"], v["interest_expense"], v["leverage_limit"])
    title = next(c[4] for c in cells if c[0] == "Income Statement" and c[1] == "A1")
    currency = next(c[4] for c in cells if c[0] == "Income Statement" and c[1] == "A2")
    return {
        "loan_id": match.group("loan"),
        "borrower_id": title.split(" - ")[0].strip(),
        "currency": currency.removeprefix("Currency:").strip(),
        **v,
        "leverage": r.leverage,
        "interest_cover": r.interest_cover,
        "headroom_pct": r.headroom_pct,
        "calc_mismatch": differs(r.leverage_exact, found["reported_leverage"])
        or differs(r.interest_cover_exact, found["reported_interest_cover"]),
    }


def conform_borrower_financials(spark: SparkSession, period_end: date) -> MergeCounts:
    validated = (
        spark.table("tessera.meta.ingestion_manifest")
        .where((func.col("source") == SOURCE) & (func.col("business_date") == period_end))
        .where(func.col("status") == "VALIDATED")
        .select(func.col("ingest_id").alias("_ingest_id"))
    )
    cells = spark.table(TABLE).join(validated, "_ingest_id").collect()  # ~40 cells per workbook
    files: dict[str, list[Cell]] = {}
    meta: dict[str, tuple[str, object]] = {}
    for c in cells:
        files.setdefault(c._ingest_id, []).append(
            (c.sheet, c.cell_ref, c.row_idx, c.col_idx, c.raw_value, c.data_type, c.number_format)
        )
        meta[c._ingest_id] = (c._file_name, c._received_at)
    decimal = DecimalType(38, 10)
    schema = StructType(
        [StructField("loan_id", StringType(), False)]
        + [
            StructField(
                n,
                StringType()
                if n in ("borrower_id", "currency")
                else BooleanType()
                if n == "calc_mismatch"
                else decimal,
            )
            for n in VALUES
        ]
        + [
            StructField("period_end", DateType(), False),
            StructField("source_file_id", StringType(), False),
            StructField("valid_from", DateType(), False),
            StructField("valid_to", DateType()),
            StructField("known_from", TimestampType(), False),
        ]
    )
    rows = []
    for file_id, file_cells in files.items():
        name, received_at = meta[file_id]
        row = financial_row(file_cells, name)
        rows.append(
            (
                row["loan_id"],
                *[row[n] for n in VALUES],
                period_end,
                file_id,
                period_end,
                None,
                received_at,
            )
        )
    staged = spark.createDataFrame(rows, schema)
    return bitemporal_merge(spark, TARGET, staged, ["loan_id", "period_end"], VALUES)


def main() -> None:
    import argparse

    from spark_jobs.common.spark_session import build_session
    from spark_jobs.ingest.load_borrower_bronze import quarter_end
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(
        description="Borrower financials -> credit.borrower_financials"
    )
    parser.add_argument("--quarter", required=True, help="e.g. 2026Q1")
    args = parser.parse_args()
    spark = build_session(Settings(), "borrower_financials")
    spark.sparkContext.setLogLevel("WARN")
    counts = conform_borrower_financials(spark, quarter_end(args.quarter))
    flagged = (
        spark.table(TARGET)
        .where(func.col("is_current") & (func.col("period_end") == quarter_end(args.quarter)))
        .where("calc_mismatch")
        .count()
    )
    print(
        f"{args.quarter}: inserted={counts.inserted} closed={counts.closed} calc_mismatch={flagged}"
    )


if __name__ == "__main__":
    main()

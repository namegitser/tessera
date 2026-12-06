"""Nightly IBOR-ABOR consistency check (P04 step 16; deep dive §15; blueprint §7.4).

    make ibor-abor-check DATE=2026-03-16

The ABOR for D is built from trades known at its knowledge cut-off k (meta.job_runs): compare
the LAST intraday snapshot at or before k, so late trades stay out of the comparison. Per (book,
security): quantity must be exactly equal (a mismatch is a lifecycle, dedup or SOD bug, or a
conformance bug); local market value differs only when the ABOR used another price (secondary
vendor, stale, override): PRICE_SOURCE_DIFF. Cost (average vs FIFO) and USD values (previous vs
current fixing) are deliberately not compared. Result: meta.dq_results check ibor_abor_consistency.
"""

from collections import Counter
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as func

from spark_jobs.common.dq import record_check

Key = tuple[str, str]


def compare(
    ibor: dict[Key, tuple[Decimal, Decimal]], abor: dict[Key, tuple[Decimal, Decimal]]
) -> list[dict[str, Any]]:
    """Pure: (book, security) -> (quantity, local MV) per side -> one status row per position."""
    rows = []
    for key in sorted(set(ibor) | set(abor)):
        i, a = ibor.get(key), abor.get(key)
        if i is None or a is None:
            status = "ONE_SIDED"
        elif i[0] != a[0]:
            status = "QTY_MISMATCH"
        elif i[1] != a[1]:
            status = "PRICE_SOURCE_DIFF"
        else:
            status = "OK"
        rows.append(
            {
                "book_id": key[0],
                "security_id": key[1],
                "status": status,
                "ibor_qty": i[0] if i else None,
                "abor_qty": a[0] if a else None,
            }
        )
    return rows


def run_check(spark: SparkSession, d: date, cutoff: datetime) -> dict[str, int]:
    last = Window.partitionBy("book_id", "security_id").orderBy(func.col("snapshot_ts").desc())
    ibor_rows = (
        spark.table("tessera.trading.positions_intraday")
        .where(
            (func.col("business_date") == func.lit(d))
            & (func.col("snapshot_ts") <= func.lit(cutoff).cast("timestamp"))
        )
        .withColumn("_rn", func.row_number().over(last))
        .where("_rn = 1 AND quantity <> 0")
        .collect()
    )
    abor_rows = (
        spark.table("tessera.accounting.positions_eod")
        .where((func.col("business_date") == func.lit(d)) & (func.col("quantity") != 0))
        .collect()
    )
    ibor = {(r.book_id, r.security_id): (r.quantity, r.market_value_local) for r in ibor_rows}
    abor = {(r.book_id, r.security_id): (r.quantity, r.mv_local) for r in abor_rows}
    rows = compare(ibor, abor)
    # Price-source differences are explained by the pricing hierarchy (reported, not failures).
    failed = [
        f"{r['book_id']}:{r['security_id']}:{r['status']}"
        for r in rows
        if r["status"] in ("QTY_MISMATCH", "ONE_SIDED")
    ]
    record_check(
        spark,
        d,
        "ibor_abor_consistency",
        "trading.positions_intraday",
        failed,
        severity="WARN",
        family="CONSISTENCY",
    )
    return dict(Counter(r["status"] for r in rows))


def main() -> None:
    import argparse

    from spark_jobs.common.spark_session import build_session
    from tessera_core.knowledge import cutoff
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    spark = build_session(Settings(), "ibor_abor_check")
    spark.sparkContext.setLogLevel("WARN")
    print(run_check(spark, args.date, cutoff(args.date)))


if __name__ == "__main__":
    main()

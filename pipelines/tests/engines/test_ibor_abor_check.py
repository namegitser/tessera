"""Spec for the nightly IBOR-ABOR consistency check (P04 step 16; deep dive §15). Written first."""

from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

from pyspark.sql import SparkSession

from engine_fixtures import insert
from spark_jobs.ibor.ibor_abor_check import compare, run_check

D = Decimal
DAY1 = date(2026, 3, 16)
CUTOFF = datetime(2026, 3, 17, 1, 30, tzinfo=UTC)


def _ibor(sec: str, qty: str, mv: str, minute: int = 0) -> dict[str, Any]:
    return {
        "business_date": DAY1,
        "snapshot_ts": datetime(2026, 3, 16, 20, minute, tzinfo=UTC),
        "book_id": "TSR-USLS",
        "security_id": sec,
        "quantity": D(qty),
        "market_value_local": D(mv),
        "currency": "USD",
    }


def _abor(sec: str, qty: str, mv: str) -> dict[str, Any]:
    return {
        "business_date": DAY1,
        "book_id": "TSR-USLS",
        "security_id": sec,
        "currency": "USD",
        "quantity": D(qty),
        "cost_local": D(0),
        "cost_base": D(0),
        "mv_local": D(mv),
    }


def test_compare_classifies_every_position() -> None:
    ibor = {
        ("TSR-USLS", "A"): (D(1200), D(138000)),
        ("TSR-USLS", "B"): (D(-1000), D(-23500)),
        ("TSR-USLS", "X"): (D(5), D(50)),
    }
    abor = {
        ("TSR-USLS", "A"): (D(1200), D(138000)),
        ("TSR-USLS", "B"): (D(-1000), D(-23400)),
        ("TSR-USLS", "Y"): (D(7), D(70)),
    }

    rows = {r["security_id"]: r["status"] for r in compare(ibor, abor)}

    assert rows == {"A": "OK", "B": "PRICE_SOURCE_DIFF", "X": "ONE_SIDED", "Y": "ONE_SIDED"}


def test_golden_day_reports_no_mismatch(spark: SparkSession, tables: list[str]) -> None:
    insert(
        spark,
        "tessera.trading.positions_intraday",
        [
            _ibor("A", "1000", "110000", minute=0),
            _ibor("A", "1200", "138000", minute=5),
            _ibor("B", "-1000", "-23500", minute=5),
        ],
    )
    insert(
        spark,
        "tessera.accounting.positions_eod",
        [_abor("A", "1200", "138000"), _abor("B", "-1000", "-23500")],
    )

    result = run_check(spark, DAY1, CUTOFF)

    assert result == {
        "OK": 2
    }  # the LAST snapshot before the cut-off is compared (1,200, not 1,000)


def test_a_skipped_cancel_is_exactly_one_qty_mismatch(
    spark: SparkSession, tables: list[str]
) -> None:
    """The IBOR missed TR-0101's CANCEL: it still holds the 50 shares the ABOR removed."""
    insert(spark, "tessera.trading.positions_intraday", [_ibor("A", "1250", "143750", minute=5)])
    insert(spark, "tessera.accounting.positions_eod", [_abor("A", "1200", "138000")])

    result = run_check(spark, DAY1, CUTOFF)

    assert result == {"QTY_MISMATCH": 1}
    (dq,) = spark.table("tessera.meta.dq_results").collect()
    assert dq.status == "FAIL" and dq.unexpected_count == 1

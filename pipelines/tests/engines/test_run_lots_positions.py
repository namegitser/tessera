"""Spec for the lots/positions runner (P03 step 4). The parts that need the HAND-BUILT engine are
xfail(strict) until it exists; positions and FX plumbing are tested now."""

from datetime import UTC, date, datetime
from decimal import Decimal

import pytest
from pyspark.sql import SparkSession

from spark_jobs.engines.run_lots_positions import fx_as_of, positions_from_lots, roll_day

D = Decimal
DAY1 = date(2026, 3, 16)


def _lot(book: str, sec: str, qty: str, cost_local: str, cost_base: str, ccy: str = "USD") -> dict:  # type: ignore[type-arg]
    return {"business_date": DAY1, "book_id": book, "security_id": sec, "currency": ccy,
            "quantity": D(qty), "cost_local": D(cost_local), "cost_base": D(cost_base)}  # fmt: skip


def test_positions_sum_lots_per_book_and_security() -> None:
    lots = [
        _lot("TSR-USLS", "A", "1000", "100000.00", "100000.00"),
        _lot("TSR-USLS", "A", "200", "22420.00", "22420.00"),
        _lot("TSR-INEQ", "C", "2000", "1900000", "22891.5662650602", "INR"),
    ]

    positions = {(p["book_id"], p["security_id"]): p for p in positions_from_lots(lots)}

    stock_a = positions[("TSR-USLS", "A")]
    assert (stock_a["quantity"], stock_a["cost_base"]) == (D(1200), D("122420.00"))
    assert positions[("TSR-INEQ", "C")]["currency"] == "INR"


def test_flat_position_disappears() -> None:
    lots = [
        _lot("TSR-USLS", "A", "100", "1000", "1000"),
        _lot("TSR-USLS", "A", "-100", "-1000", "-1000"),
    ]

    assert positions_from_lots(lots) == []


def test_fx_is_the_latest_rate_believed_at_k(spark: SparkSession, tables: list[str]) -> None:
    rows = [("USD", "INR", date(2026, 3, 13), D("84.00"), "SIMULATED_4PM", "fred.usdinr",
             datetime(2026, 3, 14, tzinfo=UTC), None, True, "i1"),
            ("USD", "INR", date(2026, 3, 16), D("84.50"), "SIMULATED_4PM", "fred.usdinr",
             datetime(2026, 3, 18, tzinfo=UTC), None, True, "i2")]  # fmt: skip
    t = "tessera.market.fx_rates"
    spark.createDataFrame(rows, spark.table(t).schema).writeTo(t).append()

    at_k = fx_as_of(spark, DAY1, datetime(2026, 3, 17, 1, 30, tzinfo=UTC))
    later = fx_as_of(spark, DAY1, datetime(2026, 3, 19, tzinfo=UTC))

    assert at_k == {"USD": D(1), "INR": D("84.00")}  # the 16 March rate was not known yet
    assert later["INR"] == D("84.50")


@pytest.mark.xfail(strict=True, raises=NotImplementedError, reason="HAND-BUILT tax-lot engine")
def test_new_lot_takes_todays_fx_and_old_lot_keeps_historical() -> None:
    opening = [
        {
            "business_date": date(2026, 3, 13),
            "lot_id": "C0",
            "book_id": "TSR-INEQ",
            "security_id": "C",
            "currency": "INR",
            "open_date": date(2026, 1, 5),
            "quantity": D(2000),
            "unit_cost_local": D(950),
            "fx_at_open": D("83.00"),
        }
    ]
    buy = [{"trade_id": "C1", "book_id": "TSR-INEQ", "security_id": "C", "currency": "INR",
            "side": "BUY", "quantity": D(100), "price": D(1000), "commission": D(0),
            "trade_date": DAY1, "event_time": datetime(2026, 3, 16, 5, tzinfo=UTC)}]  # fmt: skip

    result = roll_day(DAY1, opening, buy, {"USD": D(1), "INR": D("84.50")}, {"TSR-INEQ": "FIFO"})

    by_id = {lot["lot_id"]: lot for lot in result.lots}
    assert by_id["C0"]["fx_at_open"] == D("83.00") and by_id["C1"]["fx_at_open"] == D("84.50")
    assert by_id["C0"]["cost_base"].quantize(D("0.01")) == D("22891.57")  # INR 1,900,000 / 83

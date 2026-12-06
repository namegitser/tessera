"""build_risk_mart on a Part 22 fixture (P07 step 3; deep dive §1). Written before the job.

Stock A (USD), Stock B (USD, 2-for-1 split ex on Day 1) and Stock C (INR). Day 0 = Fri 2026-03-13,
Day 1 = Mon 2026-03-16; USD/INR 84.00 → 84.50.
"""

from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import pytest
from pyspark.sql import SparkSession

from engine_fixtures import insert
from spark_jobs.marts.build_risk_mart import RETURNS, build_risk_mart

D = Decimal
DAY0, DAY1 = date(2026, 3, 13), date(2026, 3, 16)
KNOWN = datetime(2026, 3, 16, 22, 0, tzinfo=UTC)
K = datetime(2026, 3, 17, 1, 30, tzinfo=UTC)  # k(Day 1)
SILVER = {"is_current": True, "known_from": KNOWN, "_ingest_id": "x"}


def _price(sec: str, d: date, px: str, ccy: str, source: str, **kw: Any) -> dict[str, Any]:
    row = {"security_id": sec, "price_date": d, "close_price": D(px), "currency": ccy}
    return SILVER | row | {"source": source} | kw


def _security(sec: str, ccy: str, sector: str, country: str) -> dict[str, Any]:
    return {
        "security_id": sec,
        "currency": ccy,
        "asset_class": "EQUITY",
        "sector": sector,
        "country": country,
        "attr_hash": sec,
        "valid_from": date(2020, 1, 1),
        "is_current": True,
    }


def _position(
    book: str, sec: str, ccy: str, qty: str, mv_local: str, mv_base: str
) -> dict[str, Any]:
    return {
        "business_date": DAY1,
        "book_id": book,
        "security_id": sec,
        "currency": ccy,
        "quantity": D(qty),
        "cost_local": D(0),
        "cost_base": D(0),
        "mv_local": D(mv_local),
        "mv_base": D(mv_base),
    }


@pytest.fixture
def part22(spark: SparkSession, tables: list[str]) -> SparkSession:
    us, nse = "yfinance.us_eod", "nse.bhavcopy"
    insert(
        spark,
        "tessera.market.prices_eod",
        [
            _price("A", DAY0, "110", "USD", us),
            _price("A", DAY1, "115", "USD", us),
            _price("B", DAY0, "48.00", "USD", us),
            _price("B", DAY1, "23.50", "USD", us),
            _price("C", DAY0, "1000", "INR", nse),
            _price("C", DAY1, "1010", "INR", nse),
            _price("A", DAY1, "999", "USD", "some.other_vendor"),  # not in the hierarchy
            # Corrected after k(Day 1): invisible when reading as of k.
            _price("C", DAY1, "5000", "INR", nse, known_from=datetime(2026, 3, 18, tzinfo=UTC)),
        ],
    )
    fx = SILVER | {"base_ccy": "USD", "quote_ccy": "INR", "fixing": "SIMULATED_4PM", "source": "f"}
    insert(
        spark,
        "tessera.market.fx_rates",
        [
            fx | {"rate_date": DAY0, "rate": D("84.00")},
            fx | {"rate_date": DAY1, "rate": D("84.50")},
        ],
    )
    split = SILVER | {"ca_id": "s1", "security_id": "B", "action_type": "SPLIT", "source": "y"}
    insert(
        spark,
        "tessera.market.corporate_actions",
        [split | {"ex_date": DAY1, "ratio_num": D(2), "ratio_den": D(1)}],
    )
    insert(
        spark,
        "tessera.reference.securities",
        [
            _security("A", "USD", "Tech", "US"),
            _security("B", "USD", "Energy", "US"),
            _security("C", "INR", "Banks", "IN"),
        ],
    )
    insert(
        spark,
        "tessera.accounting.positions_eod",
        [
            _position("TSR-USLS", "A", "USD", "1200", "138000", "138000.00"),
            _position("TSR-USLS", "B", "USD", "-1000", "-23500", "-23500.00"),
            _position("TSR-INEQ", "C", "INR", "2000", "2020000", "23905.33"),
        ],
    )
    return spark


def _returns(spark: SparkSession) -> dict[str, Any]:
    rows = spark.table(RETURNS).where(f"business_date = DATE '{DAY1}'").collect()
    return {r.security_id: r for r in rows}


def test_day1_returns_match_the_domain_doc(part22: SparkSession) -> None:
    build_risk_mart(part22, DAY1, K)
    r = _returns(part22)
    assert set(r) == {"A", "B", "C"}
    assert r["A"].return_base == pytest.approx(115 / 110 - 1)  # other vendor's 999 ignored
    assert r["B"].return_local == pytest.approx(-0.020833, abs=5e-7)  # split-adjusted
    assert r["B"].adj_factor == D(2)
    assert r["C"].return_local == pytest.approx(0.01)  # the late 5000 correction is invisible
    assert r["C"].return_fx == pytest.approx(-0.005917, abs=5e-7)
    assert r["C"].return_base == pytest.approx(0.004024, abs=5e-7)
    assert r["A"].return_fx == 0
    assert all(row.price_quality == "OK" and not row.is_filled for row in r.values())
    assert r["C"].known_from.astimezone(UTC) == KNOWN  # collect() gives naive local time


def test_exposures_are_signed_with_reference_attributes(part22: SparkSession) -> None:
    build_risk_mart(part22, DAY1, K)
    rows = {
        r.security_id: r
        for r in part22.table("tessera.risk_mart.exposures_daily")
        .where(f"business_date = DATE '{DAY1}'")
        .collect()
    }
    assert rows["B"].quantity == D(-1000) and rows["B"].market_value_base == D("-23500.00")
    assert (rows["C"].book_id, rows["C"].currency, rows["C"].sector) == ("TSR-INEQ", "INR", "Banks")
    assert rows["A"].country == "US" and rows["A"].asset_class == "EQUITY"
    # Loan L1 (engine config + ml/risk/config.yaml): 16 quarters left at 11.30% → A = 3.1827.
    assert rows["L1"].asset_class == "LOAN" and rows["L1"].principal_outstanding == D(500000)
    assert rows["L1"].spread_duration == pytest.approx(3.1827, abs=5e-5)


def test_rerun_writes_identical_rows(part22: SparkSession) -> None:
    build_risk_mart(part22, DAY1, K)
    first = sorted(_returns(part22).values())
    build_risk_mart(part22, DAY1, K)
    assert sorted(_returns(part22).values()) == first
    assert part22.table(RETURNS).count() == 3  # only Day 1 written; Day 0 starts the series

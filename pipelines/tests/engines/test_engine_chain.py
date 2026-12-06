"""End-to-end spec of the engine chain on Part 22 Day 1 with the two-class configuration (P03 steps
14-15): corporate actions -> pricing -> accruals -> journal -> NAV -> attribution.

Today's lot quantities are seeded (the tax-lot engine is HAND-BUILT by the owner); everything after
them runs for real. Expected values: the P03 §8 two-class worked example and §9 components. This is
an engine spec built from the phase doc, not the golden-day test (the owner's spreadsheet, P03 S5).
"""

from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import pytest
from pyspark.sql import SparkSession

from spark_jobs.engines.nav_signoff import sign
from spark_jobs.engines.run_accruals import run_accruals
from spark_jobs.engines.run_attribution import run_attribution
from spark_jobs.engines.run_corp_actions import run_corp_actions
from spark_jobs.engines.run_journal import run_journal
from spark_jobs.engines.run_nav import run_nav
from spark_jobs.engines.run_pricing import run_pricing

D = Decimal
DAY0, DAY1 = date(2026, 3, 13), date(2026, 3, 16)
K = datetime(2026, 3, 17, 1, 30, tzinfo=UTC)
USLS, INEQ = "TSR-USLS", "TSR-INEQ"


def _insert(spark: SparkSession, table: str, rows: list[dict[str, Any]]) -> None:
    schema = spark.table(table).schema
    data = [tuple(r.get(f.name) for f in schema.fields) for r in rows]
    spark.createDataFrame(data, schema).writeTo(table).append()


def _lot(lot: str, book: str, sec: str, ccy: str, qty: str, unit: str, fx: str) -> dict[str, Any]:
    q, u, f = D(qty), D(unit), D(fx)
    return {
        "business_date": DAY0,
        "lot_id": lot,
        "book_id": book,
        "security_id": sec,
        "currency": ccy,
        "open_date": date(2026, 1, 5),
        "quantity": q,
        "unit_cost_local": u,
        "cost_local": q * u,
        "fx_at_open": f,
        "cost_base": q * u / f,
    }


def _position(
    d: date, book: str, sec: str, ccy: str, qty: str, cost_local: str, cost_base: str, **valued: Any
) -> dict[str, Any]:
    return {
        "business_date": d,
        "book_id": book,
        "security_id": sec,
        "currency": ccy,
        "quantity": D(qty),
        "cost_local": D(cost_local),
        "cost_base": D(cost_base),
    } | valued


def _seed(spark: SparkSession) -> None:
    known = datetime(2026, 3, 16, 22, 0, tzinfo=UTC)
    _insert(
        spark,
        "tessera.accounting.tax_lots",
        [
            _lot("A0", USLS, "A", "USD", "1000", "100", "1"),
            _lot("B0", USLS, "B", "USD", "-500", "50", "1"),
            _lot("C0", INEQ, "C", "INR", "2000", "950", "83"),
        ],
    )
    c_cost = str(D(1900000) / D(83))
    _insert(
        spark,
        "tessera.accounting.positions_eod",
        [  # Day 0, valued (Part 22.1)
            _position(
                DAY0,
                USLS,
                "A",
                "USD",
                "1000",
                "100000",
                "100000",
                price=D(110),
                fx_rate=D(1),
                mv_local=D(110000),
                mv_base=D("110000.00"),
                unrealised_base=D("10000.00"),
            ),
            _position(
                DAY0,
                USLS,
                "B",
                "USD",
                "-500",
                "-25000",
                "-25000",
                price=D(48),
                fx_rate=D(1),
                mv_local=D(-24000),
                mv_base=D("-24000.00"),
                unrealised_base=D("1000.00"),
            ),
            _position(
                DAY0,
                INEQ,
                "C",
                "INR",
                "2000",
                "1900000",
                c_cost,
                price=D(1000),
                fx_rate=D(84),
                mv_local=D(2000000),
                mv_base=D("23809.52"),
                unrealised_base=D("917.95"),
            ),
            # Day 1 quantities/costs as the lot engine would leave them (after the split, + 200 A)
            _position(DAY1, USLS, "A", "USD", "1200", "122420", "122420"),
            _position(DAY1, USLS, "B", "USD", "-1000", "-25000", "-25000"),
            _position(DAY1, INEQ, "C", "INR", "2000", "1900000", c_cost),
        ],
    )
    price = {"is_current": True, "known_from": known, "_ingest_id": "x", "price_date": DAY1}
    _insert(
        spark,
        "tessera.market.prices_eod",
        [
            price
            | {
                "security_id": "A",
                "close_price": D(115),
                "currency": "USD",
                "source": "yfinance.us_eod",
            },
            price
            | {
                "security_id": "B",
                "close_price": D("23.50"),
                "currency": "USD",
                "source": "yfinance.us_eod",
            },
            price
            | {
                "security_id": "C",
                "close_price": D(1010),
                "currency": "INR",
                "source": "nse.bhavcopy",
            },
        ],
    )
    fx = {
        "base_ccy": "USD",
        "quote_ccy": "INR",
        "fixing": "SIMULATED_4PM",
        "source": "fred.usdinr",
        "is_current": True,
        "_ingest_id": "x",
    }
    _insert(
        spark,
        "tessera.market.fx_rates",
        [
            fx
            | {
                "rate_date": DAY0,
                "rate": D("84.00"),
                "known_from": datetime(2026, 3, 14, tzinfo=UTC),
            },
            fx | {"rate_date": DAY1, "rate": D("84.50"), "known_from": known},
        ],
    )
    ca = {
        "ex_date": DAY1,
        "source": "yfinance.actions",
        "known_from": known,
        "is_current": True,
        "_ingest_id": "x",
    }
    _insert(
        spark,
        "tessera.market.corporate_actions",
        [
            ca
            | {
                "ca_id": "CA-A",
                "security_id": "A",
                "action_type": "DIVIDEND",
                "cash_amount": D("0.50"),
                "currency": "USD",
            },
            ca
            | {
                "ca_id": "CA-B",
                "security_id": "B",
                "action_type": "SPLIT",
                "ratio_num": D(2),
                "ratio_den": D(1),
            },
        ],
    )
    _insert(
        spark,
        "tessera.trading.trades",
        [
            {
                "trade_id": "TR-0100",
                "version": 1,
                "event_id": "e1",
                "event_type": "NEW",
                "status": "ACTIVE",
                "fund_id": "TSR",
                "book_id": USLS,
                "security_id": "A",
                "side": "BUY",
                "quantity": D(200),
                "signed_quantity": D(200),
                "price": D(112),
                "commission": D(20),
                "fees": D(0),
                "trade_currency": "USD",
                "settle_currency": "USD",
                "trade_date": DAY1,
                "settle_date": date(2026, 3, 17),
                "counterparty_id": "BRK",
                "event_time": known,
                "valid_from": DAY1,
                "known_from": datetime(2026, 3, 16, 14, 2, tzinfo=UTC),
                "is_current": True,
                "_ingest_id": "x",
            }
        ],
    )
    _insert(
        spark,
        "tessera.accounting.journal_entries",
        [  # opening cash at the prime broker
            {
                "business_date": DAY0,
                "entry_id": "OPENING:cash",
                "line_no": 1,
                "book_id": USLS,
                "account_code": "1000",
                "debit": D("1000000.00"),
                "credit": D(0),
                "currency": "USD",
                "event_type": "OPENING",
                "source_id": "cash",
            },
            {
                "business_date": DAY0,
                "entry_id": "OPENING:cash",
                "line_no": 2,
                "book_id": USLS,
                "account_code": "3000",
                "debit": D(0),
                "credit": D("1000000.00"),
                "currency": "USD",
                "event_type": "OPENING",
                "source_id": "cash",
            },
        ],
    )


def _run(spark: SparkSession) -> Any:
    for step in (run_corp_actions, run_pricing, run_accruals, run_journal, run_nav):
        step(spark, DAY1, K)
    return run_attribution(spark, DAY1, K)


def test_part22_two_class_chain(spark: SparkSession, tables: list[str]) -> None:
    _seed(spark)

    result = _run(spark)

    navs = {r.share_class_id: r for r in spark.table("tessera.accounting.nav").collect()}
    assert (navs["A"].nav, navs["A"].nav_per_share) == (D("969156.38"), D("16.1526"))
    assert (navs["I"].nav, navs["I"].nav_per_share) == (D("646243.27"), D("16.1561"))
    assert {r.nav_status for r in navs.values()} == {"DRAFT"}
    lines = {(x.security_id, x.component): x.amount for x in result.lines}
    assert lines[("A", "price")] == D("5000.00") and lines[("A", "trading")] == D("600.00")
    assert lines[("B", "price")] == D("500.00")  # split-adjusted: 48.00 -> 24.00
    assert (lines[("C", "price")], lines[("C", "fx")]) == (D("238.10"), D("-142.29"))
    assert result.residual == D("0.00") and navs["A"].residual_flag is False
    unbalanced = spark.sql("""
        SELECT entry_id FROM tessera.accounting.journal_entries
        GROUP BY entry_id HAVING sum(debit) <> sum(credit)""").count()
    assert unbalanced == 0


def test_rerun_is_identical_and_signed_off_nav_is_never_overwritten(
    spark: SparkSession, tables: list[str]
) -> None:
    _seed(spark)
    _run(spark)
    before = sorted(
        (r.share_class_id, r.nav, r.nav_version)
        for r in spark.table("tessera.accounting.nav").collect()
    )

    _run(spark)  # a re-run of a DRAFT day replaces it with the same numbers

    after = sorted(
        (r.share_class_id, r.nav, r.nav_version)
        for r in spark.table("tessera.accounting.nav").collect()
    )
    assert after == before
    assert sign(spark, DAY1, "REVIEW", maker="ana", checker=None) == "REVIEWED"
    with pytest.raises(ValueError, match="checker"):
        sign(spark, DAY1, "SIGN_OFF", maker=None, checker="ana")  # the reviewer cannot sign off
    assert sign(spark, DAY1, "SIGN_OFF", maker=None, checker="raj") == "SIGNED_OFF"
    with pytest.raises(ValueError, match="restatement"):
        run_nav(spark, DAY1, K)

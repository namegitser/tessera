"""Part 22 Day 1 state for the engine-chain specs (a plain module: conftest cannot be imported).

Today's lot quantities are seeded because the tax-lot engine is HAND-BUILT by the owner.
"""

from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

from pyspark.sql import SparkSession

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


def insert(spark: SparkSession, table: str, rows: list[dict[str, Any]]) -> None:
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


def seed(spark: SparkSession) -> None:
    known = datetime(2026, 3, 16, 22, 0, tzinfo=UTC)
    insert(
        spark,
        "tessera.accounting.tax_lots",
        [
            _lot("A0", USLS, "A", "USD", "1000", "100", "1"),
            _lot("B0", USLS, "B", "USD", "-500", "50", "1"),
            _lot("C0", INEQ, "C", "INR", "2000", "950", "83"),
        ],
    )
    c_cost = str(D(1900000) / D(83))
    insert(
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
    insert(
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
    insert(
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
    insert(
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
    insert(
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
    insert(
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


def run_chain(spark: SparkSession) -> Any:
    for step in (run_corp_actions, run_pricing, run_accruals, run_journal, run_nav):
        step(spark, DAY1, K)
    return run_attribution(spark, DAY1, K)

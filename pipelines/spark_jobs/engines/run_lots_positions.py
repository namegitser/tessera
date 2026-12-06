"""Lots and positions for one business date (P03 step 4; deep dive §1, §3).

    make engines DATE=2026-03-16 STEP=lots

S_d = f(S_{d-1}, trades_d(k)): yesterday's open lots plus today's trade versions believed at the
knowledge cut-off k roll forward through the tax-lot engine (lots.roll_forward, HAND-BUILT by the
owner), per (book, security). Everything around the engine is here: inputs, historical-FX base
costs, realised P&L in base currency, exceptions, positions, and the per-date overwrite.

Scale: a few hundred positions and trades a day, so one date's inputs are collected to the driver
and the pure functions run there (ADR 0007).
"""

import os
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as func

from spark_jobs.common.bitemporal import as_of
from spark_jobs.engines.core.lots import Lot, LotTrade, Method, roll_forward
from spark_jobs.engines.io import replace_slice
from tessera_core.money import MONEY_CONTEXT

TRADES = "tessera.trading.trades"
FX = "tessera.market.fx_rates"
LOTS = "tessera.accounting.tax_lots"
CLOSURES = "tessera.accounting.lot_closures"
POSITIONS = "tessera.accounting.positions_eod"
EXCEPTIONS = "tessera.accounting.engine_exceptions"
CONFIG = Path(__file__).with_name("config.yaml")


def config() -> dict[str, Any]:
    """The engine configuration; TESSERA_ENGINE_CONFIG points elsewhere (the golden day's own)."""
    path = Path(os.environ.get("TESSERA_ENGINE_CONFIG", str(CONFIG)))
    loaded: dict[str, Any] = yaml.safe_load(path.read_text(encoding="utf-8"))
    return loaded


@dataclass(frozen=True)
class DayResult:
    lots: list[dict[str, Any]]
    closures: list[dict[str, Any]]
    exceptions: list[dict[str, Any]]


def _base(local: Decimal, fx: Decimal) -> Decimal:
    """Local amount -> USD with a 'local per 1 USD' rate (USD/INR 84.50: INR 2,020,000 -> 23,905.33
    once booked). Unrounded: booking rounds."""
    return MONEY_CONTEXT.divide(local, fx)


def roll_day(
    business_date: date,
    opening: list[dict[str, Any]],
    trades: list[dict[str, Any]],
    fx: dict[str, Decimal],
    methods: dict[str, Method],
) -> DayResult:
    """Pure: opening lot rows + today's trade rows -> lot rows, closure rows, exceptions."""
    groups: dict[tuple[str, str], dict[str, list[dict[str, Any]]]] = defaultdict(
        lambda: {"opening": [], "trades": []}
    )
    for row in opening:
        groups[(row["book_id"], row["security_id"])]["opening"].append(row)
    for row in trades:
        groups[(row["book_id"], row["security_id"])]["trades"].append(row)

    lots, closures, exceptions = [], [], []
    for (book, security), rows in sorted(groups.items()):
        known = {r["lot_id"]: r for r in rows["opening"]}
        currency = (rows["opening"] or rows["trades"])[0]["currency"]
        method = methods[book]
        result = roll_forward(
            [
                Lot(r["lot_id"], r["open_date"], r["quantity"], r["unit_cost_local"])
                for r in rows["opening"]
            ],  # fmt: skip
            [
                LotTrade(
                    t["trade_id"],
                    t["side"],
                    t["quantity"],
                    t["price"],
                    t["commission"],
                    t["trade_date"],
                    t["event_time"],
                )
                for t in rows["trades"]
            ],  # fmt: skip
            method,
        )
        for lot in result.lots:
            # A lot opened today takes today's FX; an older lot keeps its historical rate.
            fx_open = known[lot.lot_id]["fx_at_open"] if lot.lot_id in known else fx[currency]
            cost_local = MONEY_CONTEXT.multiply(lot.quantity, lot.unit_cost)
            lots.append({
                "business_date": business_date, "lot_id": lot.lot_id, "book_id": book,
                "security_id": security, "currency": currency, "open_date": lot.open_date,
                "quantity": lot.quantity, "unit_cost_local": lot.unit_cost,
                "cost_local": cost_local, "fx_at_open": fx_open,
                "cost_base": _base(cost_local, fx_open),
            })  # fmt: skip
        for c in result.closures:
            closures.append({
                "business_date": business_date, "lot_id": c.lot_id, "book_id": book,
                "security_id": security, "closing_trade_id": c.closing_trade_id,
                "quantity": c.quantity, "unit_cost": c.unit_cost, "close_price": c.close_price,
                "realised_local": c.realised, "realised_base": _base(c.realised, fx[currency]),
                "method": method,
            })  # fmt: skip
        for trade_id in result.rejected:
            exceptions.append({
                "business_date": business_date, "engine": "lots", "book_id": book,
                "security_id": security, "ref_id": trade_id,
                "reason": "relief larger than the position (SELL/cover exceeds holding)",
            })  # fmt: skip
    return DayResult(lots, closures, exceptions)


def positions_from_lots(lots: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Pure: sum lots per (book, security). Valuation columns are filled by pricing (session 4)."""
    totals: dict[tuple[date, str, str, str], list[Decimal]] = {}
    for lot in lots:
        key = (lot["business_date"], lot["book_id"], lot["security_id"], lot["currency"])
        acc = totals.setdefault(key, [Decimal(0), Decimal(0), Decimal(0)])
        acc[0] += lot["quantity"]
        acc[1] += lot["cost_local"]
        acc[2] += lot["cost_base"]
    return [
        {
            "business_date": d,
            "book_id": b,
            "security_id": s,
            "currency": c,
            "quantity": q,
            "cost_local": cl,
            "cost_base": cb,
        }  # fmt: skip
        for (d, b, s, c), (q, cl, cb) in sorted(totals.items())
        if q != 0
    ]


# ---- Spark I/O ----------------------------------------------------------------------------------


def fx_as_of(spark: SparkSession, business_date: date, k: datetime) -> dict[str, Decimal]:
    """Local-per-USD rate per currency: the latest rate dated <= d, as believed at k (FRED lags)."""
    rates = {"USD": Decimal(1)}
    rows = (
        as_of(spark.table(FX), k)
        .where((func.col("base_ccy") == "USD") & (func.col("rate_date") <= func.lit(business_date)))
        .groupBy("quote_ccy")
        .agg(func.max_by("rate", "rate_date").alias("rate"))
        .collect()
    )
    rates |= {r.quote_ccy: r.rate for r in rows}
    return rates


def _rows(df: DataFrame) -> list[dict[str, Any]]:
    return [r.asDict() for r in df.collect()]


def _overwrite(spark: SparkSession, table: str, rows: list[dict[str, Any]], d: date) -> None:
    """Replace exactly partition d (even with no rows: a stale partition must not survive)."""
    schema = spark.table(table).schema
    frame = spark.createDataFrame(
        [tuple(r.get(f.name) for f in schema.fields) for r in rows], schema
    )
    frame.writeTo(table).overwrite(func.col("business_date") == func.lit(d))


def run_lots_positions(spark: SparkSession, business_date: date, k: datetime) -> DayResult:
    from spark_jobs.engines.run_corp_actions import apply_actions, load_actions, opening_lots

    methods = config()["lot_relief"]
    # Corporate actions of d apply to the lots held at the close of d-1, BEFORE the trades of d
    # (P03 §1): the same pure function run_corp_actions uses, so both see the same lots.
    opening, _ = apply_actions(
        opening_lots(spark, business_date), load_actions(spark, business_date, k), methods
    )
    trades = _rows(
        as_of(spark.table(TRADES), k)
        .where(
            (func.col("trade_date") == func.lit(business_date)) & (func.col("status") == "ACTIVE")
        )
        .select(
            "trade_id",
            "book_id",
            "security_id",
            func.col("trade_currency").alias("currency"),
            "side",
            "quantity",
            "price",
            "commission",
            "trade_date",
            "event_time",
        )  # fmt: skip
    )
    result = roll_day(business_date, opening, trades, fx_as_of(spark, business_date, k), methods)
    _overwrite(spark, LOTS, result.lots, business_date)
    _overwrite(spark, CLOSURES, result.closures, business_date)
    _overwrite(spark, POSITIONS, positions_from_lots(result.lots), business_date)
    replace_slice(
        spark,
        EXCEPTIONS,
        result.exceptions,
        f"t.business_date = DATE '{business_date}' AND t.engine = 'lots'",
        ["business_date", "engine", "book_id", "security_id", "ref_id", "reason"],
    )
    return result

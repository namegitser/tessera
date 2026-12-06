"""P&L attribution and its residual for one business date (P03 step 15; §9), step 7.

    make engines DATE=2026-03-16 STEP=attribution

Builds one attribution Position per security held at either close, with split-adjusted opening
quantity and prior price (a 2-for-1 split: 500 @ 48.00 becomes 1,000 @ 24.00), today's trades and
commissions, and the day's FX. Fund-level components come from the entitlements, accruals and
class fees. residual = fund NAV change - net subscriptions - explained; it is written to the
attribution table (component RESIDUAL) and onto the day's NAV row with its flag.
"""

from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as func

from spark_jobs.common.bitemporal import as_of
from spark_jobs.engines.core.attribution import Attribution, Position, attribute, residual_flag
from spark_jobs.engines.core.corp_actions import Action
from spark_jobs.engines.core.pricing import choose_price

NAV = "tessera.accounting.nav"
ATTRIBUTION = "tessera.accounting.pnl_attribution"
SIGN = {"BUY": 1, "BUY_TO_COVER": 1, "SELL": -1, "SHORT_SELL": -1}


def split_factor(actions: list[Action]) -> tuple[Decimal, Decimal]:
    """(quantity factor, price factor) of today's forward/reverse splits and bonus issues."""
    num, den = Decimal(1), Decimal(1)
    for a in actions:
        if a.action_type in ("SPLIT", "BONUS") and a.ratio_num and a.ratio_den:
            num, den = num * a.ratio_num, den * a.ratio_den
    return num / den, den / num


def build_positions(
    prior: list[dict[str, Any]],
    today: list[dict[str, Any]],
    trades: list[dict[str, Any]],
    prices_now: dict[str, Decimal],
    fx: dict[str, Decimal],
    actions: dict[str, list[Action]],
) -> list[Position]:
    """Pure: everything a position's price, FX, trading and commission effects need."""
    by_key: dict[tuple[str, str], dict[str, Any]] = {}
    for p in prior:
        by_key[(p["book_id"], p["security_id"])] = {"prior": p, "currency": p["currency"]}
    for p in today:
        by_key.setdefault((p["book_id"], p["security_id"]), {"currency": p["currency"]})
    day_trades: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for t in trades:
        day_trades[(t["book_id"], t["security_id"])].append(t)
        by_key.setdefault((t["book_id"], t["security_id"]), {"currency": t["currency"]})
    positions = []
    for (book, security), info in sorted(by_key.items()):
        qf, pf = split_factor(actions.get(security, []))
        prior_row = info.get("prior")
        p_now = prices_now.get(security)
        if p_now is None:
            continue  # unpriced: the pricing step listed it as an exception
        ccy = info["currency"]
        rate_now = fx[ccy]
        rows = day_trades[(book, security)]
        positions.append(
            Position(
                security_id=security,
                q_open=prior_row["quantity"] * qf if prior_row else Decimal(0),
                p_prev=prior_row["price"] * pf
                if prior_row and prior_row["price"] is not None
                else p_now,
                p_now=p_now,
                rate_prev=prior_row["fx_rate"] if prior_row and prior_row["fx_rate"] else rate_now,
                rate_now=rate_now,
                trades=[(t["quantity"] * SIGN[t["side"]], t["price"]) for t in rows],
                commission=sum((t["commission"] for t in rows), Decimal(0)),
                book_id=book,
            )
        )
    return positions


def fund_components(
    entitlements: list[dict[str, Any]],
    accruals: list[dict[str, Any]],
    fees: list[dict[str, Any]],
    fx: dict[str, Decimal],
) -> dict[str, Decimal]:
    """Pure: income, financing, fees and corporate-action effects of the day, in USD."""
    from spark_jobs.engines.core.fx import to_base

    def usd(row: dict[str, Any], field: str) -> Decimal:
        return to_base(row[field], fx[row["currency"]])

    income = sum(
        (
            usd(e, "amount")
            for e in entitlements
            if e["kind"] in ("DIVIDEND_RECEIVABLE", "MANUFACTURED_DIVIDEND_PAYABLE")
        ),
        Decimal(0),
    )
    income += sum(
        (
            usd(a, "booked_amount")
            for a in accruals
            if a["accrual_type"] in ("LOAN_INTEREST", "PIK")
        ),
        Decimal(0),
    )
    financing = -sum(
        (
            usd(a, "booked_amount")
            for a in accruals
            if a["accrual_type"] in ("BORROW_FEE", "DEBIT_INTEREST")
        ),
        Decimal(0),
    )
    corp = sum(
        (
            usd(e, "realised")
            for e in entitlements
            if e["kind"] in ("CASH_IN_LIEU", "MERGER_PROCEEDS")
        ),
        Decimal(0),
    )
    return {
        "income": income,
        "financing": financing,
        "fees": -sum((f["accrued_today"] for f in fees), Decimal(0)),
        "corp_actions": corp,
    }


def _latest_navs(spark: SparkSession, d: date) -> list[Any]:
    rows = spark.table(NAV).where(func.col("business_date") == func.lit(d)).collect()
    latest: dict[str, Any] = {}
    for r in rows:
        if r.share_class_id not in latest or r.nav_version > latest[r.share_class_id].nav_version:
            latest[r.share_class_id] = r
    return list(latest.values())


def run_attribution(spark: SparkSession, d: date, k: datetime) -> Attribution:
    from spark_jobs.engines.run_corp_actions import load_actions
    from spark_jobs.engines.run_journal import _date_rows, _prior_rows
    from spark_jobs.engines.run_lots_positions import config, fx_as_of
    from spark_jobs.engines.run_pricing import price_candidates

    cfg = config()
    prior = _prior_rows(spark, "tessera.accounting.positions_eod", d)
    today = _date_rows(spark, "tessera.accounting.positions_eod", d)
    trades = [
        r.asDict()
        for r in as_of(spark.table("tessera.trading.trades"), k)
        .where((func.col("trade_date") == func.lit(d)) & (func.col("status") == "ACTIVE"))
        .select(
            "book_id",
            "security_id",
            func.col("trade_currency").alias("currency"),
            "side",
            "quantity",
            "price",
            "commission",
        )
        .collect()
    ]
    securities = sorted({r["security_id"] for r in prior + today + trades})
    candidates = price_candidates(spark, d, k, securities, int(cfg["max_stale_days"]))
    prices_now = {}
    for s in securities:
        ccy = next(r["currency"] for r in prior + today + trades if r["security_id"] == s)
        price, _, _ = choose_price(candidates[s], d, cfg["price_sources"].get(ccy, []))
        if price is not None:
            prices_now[s] = price
    fx = fx_as_of(spark, d, k)
    positions = build_positions(prior, today, trades, prices_now, fx, load_actions(spark, d, k))
    components = fund_components(
        _date_rows(spark, "tessera.accounting.ca_entitlements", d),
        _date_rows(spark, "tessera.accounting.accruals", d),
        _date_rows(spark, "tessera.accounting.fees", d),
        fx,
    )
    navs_now = _latest_navs(spark, d)
    earlier = spark.table(NAV).where(func.col("business_date") < func.lit(d))
    last = earlier.agg(func.max("business_date")).collect()[0][0]
    nav_prev = (
        sum((r.nav for r in _latest_navs(spark, last)), Decimal(0))
        if last
        else Decimal(cfg["opening_nav"])
    )
    nav_now = sum((r.nav for r in navs_now), Decimal(0))
    result = attribute(positions, components, nav_now, nav_prev, Decimal(0))

    rows = [
        (d, line.book_id or None, line.security_id, line.component, line.amount)
        for line in result.lines
    ] + [(d, None, None, "RESIDUAL", result.residual)]
    spark.createDataFrame(rows, spark.table(ATTRIBUTION).schema).writeTo(ATTRIBUTION).overwrite(
        func.col("business_date") == func.lit(d)
    )
    flag = residual_flag(result.residual, nav_now)
    for r in navs_now:  # the residual is a fund-level control: stamp it on every class row
        spark.sql(f"""
            UPDATE {NAV} SET attribution_residual = {result.residual}, residual_flag = {flag}
            WHERE business_date = DATE '{d}' AND share_class_id = '{r.share_class_id}'
              AND nav_version = {r.nav_version}
        """)  # noqa: S608 (values computed here: a Decimal, a bool, a date, a class id from the table)
    return result

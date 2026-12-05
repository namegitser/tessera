"""Double-entry journal and cash for one business date (P03 step 11; deep dive §5), step 5.

    make engines DATE=2026-03-16 STEP=journal

Entries in the base currency (USD), each built with `posting` so it balances by construction:
- trades of d: BUY Dr 1100 / Cr 2000; SHORT_SELL Dr 1230 / Cr 2050; SELL and BUY_TO_COVER relieve
  cost at the lots' historical FX and plug realised P&L to 4100 (from today's lot closures);
- corporate action entitlements of d (dividends, manufactured dividends, cash in lieu, mergers);
- accruals of d (loan interest, PIK, borrow fees, debit interest);
- settlements: trades settling on d move payable/receivable to cash (1000);
- mark to market: the change in each position's unrealised P&L, with the FX part in 4210.
Cash balances (local currency) = the previous balance + today's settlement cash.
"""

from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as func

from spark_jobs.common.bitemporal import as_of
from spark_jobs.engines.core.fx import to_base
from spark_jobs.engines.core.journal import Entry, posting
from spark_jobs.engines.core.money import book
from tessera_core.money import MONEY_CONTEXT

TRADES = "tessera.trading.trades"
JOURNAL = "tessera.accounting.journal_entries"
CASH = "tessera.accounting.cash_balances"
ZERO = Decimal(0)
ACCRUAL_ACCOUNTS = {  # accrual type -> (debit account, plug account)
    "LOAN_INTEREST": ("1200", "4010"),
    "PIK": ("1205", "4020"),
    "BORROW_FEE": ("5020", "2120"),
    "DEBIT_INTEREST": ("5040", "2140"),
}


def _cash_flow(t: dict[str, Any]) -> Decimal:
    """Local cash a trade moves at settlement: buys and covers pay, sells and shorts receive."""
    gross = MONEY_CONTEXT.multiply(t["quantity"], t["price"])
    commission: Decimal = t["commission"]
    if t["side"] in ("BUY", "BUY_TO_COVER"):
        return -(gross + commission)
    return gross - commission


def build_entries(
    d: date,
    fx: dict[str, Decimal],
    trades: list[dict[str, Any]],
    closures: list[dict[str, Any]],
    entitlements: list[dict[str, Any]],
    accruals: list[dict[str, Any]],
    settling: list[dict[str, Any]],
    positions: list[dict[str, Any]],
    prior_positions: list[dict[str, Any]],
) -> list[tuple[str, str, Entry]]:
    """Pure: today's events -> (book_id, currency, entry). Amounts booked in USD."""

    def usd(local: Decimal, currency: str) -> Decimal:
        return book(to_base(local, fx[currency]))

    out: list[tuple[str, str, Entry]] = []
    relieved: dict[str, Decimal] = defaultdict(lambda: ZERO)  # trade -> cost relieved, USD
    for c in closures:  # cost at the lot's historical FX (quantity positive, unit cost local)
        relieved[c["closing_trade_id"]] += MONEY_CONTEXT.divide(
            MONEY_CONTEXT.multiply(c["quantity"], c["unit_cost"]), c["fx_at_open"]
        )
    for t in trades:
        ccy, flow = t["currency"], usd(abs(_cash_flow(t)), t["currency"])
        eid, side = f"{t['side']}:{t['trade_id']}", t["side"]
        if side == "BUY":
            e = posting(eid, "BUY", [("1100", flow)], "2000")
        elif side == "SHORT_SELL":
            e = posting(eid, "SHORT_SELL", [("1230", flow)], "2050")
        elif t["trade_id"] not in relieved:
            continue  # a rejected SELL/cover (engine exceptions): nothing happened
        elif side == "SELL":
            e = posting(
                eid, "SELL", [("1230", flow), ("1100", -book(relieved[t["trade_id"]]))], "4100"
            )
        else:  # BUY_TO_COVER: the short liability (its proceeds) is relieved, the payable grows
            e = posting(
                eid,
                "BUY_TO_COVER",
                [("2050", book(relieved[t["trade_id"]])), ("2000", -flow)],
                "4100",
            )
        out.append((t["book_id"], ccy, e))
    for n in entitlements:
        ccy, amount, eid = (
            n["currency"],
            usd(n["amount"], n["currency"]),
            f"CA:{n['ca_id']}:{n['book_id']}",
        )
        if n["kind"] == "DIVIDEND_RECEIVABLE":
            e = posting(eid, "DIVIDEND", [("1210", amount)], "4000")
        elif n["kind"] == "MANUFACTURED_DIVIDEND_PAYABLE":
            e = posting(eid, "MANUFACTURED_DIVIDEND", [("5030", -amount)], "2130")
        else:  # CASH_IN_LIEU, MERGER_PROCEEDS: receivable in, cost of what was disposed out
            cost = usd(n["amount"] - n["realised"], ccy)
            e = posting(eid, n["kind"], [("1220", amount), ("1100", -cost)], "4100")
        out.append((n["book_id"], ccy, e))
    for a in accruals:
        debit, plug = ACCRUAL_ACCOUNTS[a["accrual_type"]]
        eid = f"{a['accrual_type']}:{a['instrument_id']}:{a['book_id']}"
        out.append(
            (
                a["book_id"],
                a["currency"],
                posting(
                    eid, a["accrual_type"], [(debit, usd(a["booked_amount"], a["currency"]))], plug
                ),
            )
        )
    for t in settling:
        ccy, flow = t["currency"], usd(_cash_flow(t), t["currency"])  # signed: + received
        open_account = "2000" if t["side"] in ("BUY", "BUY_TO_COVER") else "1230"
        out.append(
            (
                t["book_id"],
                ccy,
                posting(f"SETTLE:{t['trade_id']}", "SETTLEMENT", [("1000", flow)], open_account),
            )
        )
    prior = {(p["book_id"], p["security_id"]): p for p in prior_positions}
    today = {(p["book_id"], p["security_id"]): p for p in positions}
    for key in sorted(set(prior) | set(today)):
        now, before = today.get(key), prior.get(key)
        if (now and now["unrealised_base"] is None) or (
            before and before["unrealised_base"] is None
        ):
            continue  # not priced: no mark to market (pricing hierarchy, session 4)
        u_now = now["unrealised_base"] if now else ZERO
        u_before = before["unrealised_base"] if before else ZERO
        fx_part = ZERO
        if now and before and now["currency"] != "USD":  # FX effect on today's local value
            ctx = MONEY_CONTEXT
            fx_part = book(
                ctx.multiply(
                    now["mv_local"],
                    ctx.divide(1, now["fx_rate"]) - ctx.divide(1, before["fx_rate"]),
                )
            )
        short = (now or before)["quantity"] < 0  # type: ignore[index]
        legs = [("2050" if short else "1150", book(u_now - u_before)), ("4210", -fx_part)]
        e = posting(f"MTM:{key[0]}:{key[1]}", "MTM", legs, "4200")
        if e.lines:
            out.append((key[0], (now or before)["currency"], e))  # type: ignore[index]
    return out


def cash_balances(
    d: date,
    prior: list[dict[str, Any]],
    settling: list[dict[str, Any]],
    unsettled: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Pure: previous balance + today's settlement cash; projected adds trades not yet settled."""
    balance: dict[tuple[str, str], Decimal] = defaultdict(lambda: ZERO)
    projected: dict[tuple[str, str], Decimal] = defaultdict(lambda: ZERO)
    for c in prior:
        balance[(c["book_id"], c["currency"])] += c["balance"]
    for t in settling:
        balance[(t["book_id"], t["currency"])] += _cash_flow(t)
    for t in unsettled:
        projected[(t["book_id"], t["currency"])] += _cash_flow(t)
    keys = sorted(set(balance) | set(projected))
    return [
        {
            "business_date": d,
            "book_id": b,
            "currency": c,
            "balance": balance[(b, c)],
            "projected_balance": balance[(b, c)] + projected[(b, c)],
        }
        for b, c in keys
    ]


def journal_rows(d: date, entries: list[tuple[str, str, Entry]]) -> list[dict[str, Any]]:
    return [
        {
            "business_date": d,
            "entry_id": e.entry_id,
            "line_no": i,
            "book_id": book_id,
            "account_code": line.account,
            "debit": line.debit,
            "credit": line.credit,
            "currency": ccy,
            "event_type": e.event_type,
            "source_id": e.entry_id.split(":", 1)[1],
        }
        for book_id, ccy, e in entries
        for i, line in enumerate(e.lines, start=1)
    ]


# ---- Spark I/O ----------------------------------------------------------------------------------


def _date_rows(spark: SparkSession, table: str, d: date) -> list[dict[str, Any]]:
    return [
        r.asDict()
        for r in spark.table(table).where(func.col("business_date") == func.lit(d)).collect()
    ]


def _prior_rows(spark: SparkSession, table: str, d: date) -> list[dict[str, Any]]:
    earlier = spark.table(table).where(func.col("business_date") < func.lit(d))
    last = earlier.agg(func.max("business_date")).collect()[0][0]
    return _date_rows(spark, table, last) if last else []


def _write(spark: SparkSession, table: str, rows: list[dict[str, Any]], d: date) -> None:
    schema = spark.table(table).schema
    frame = spark.createDataFrame(
        [tuple(r.get(f.name) for f in schema.fields) for r in rows], schema
    )
    frame.writeTo(table).overwrite(func.col("business_date") == func.lit(d))


def run_journal(spark: SparkSession, d: date, k: datetime) -> list[tuple[str, str, Entry]]:
    from spark_jobs.engines.run_lots_positions import fx_as_of

    trades = (
        as_of(spark.table(TRADES), k)
        .where(func.col("status") == "ACTIVE")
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
            "settle_date",
        )
    )
    today = [r.asDict() for r in trades.where(func.col("trade_date") == func.lit(d)).collect()]
    settling = [
        r.asDict()
        for r in trades.where(
            (func.col("settle_date") == func.lit(d)) & (func.col("trade_date") < func.lit(d))
        ).collect()
    ]
    unsettled = [
        r.asDict()
        for r in trades.where(
            (func.col("trade_date") <= func.lit(d)) & (func.col("settle_date") > func.lit(d))
        ).collect()
    ]
    # Closures need each lot's historical FX, from the lot snapshots (today's for new lots).
    fx_open = {
        r["lot_id"]: r["fx_at_open"] for r in _prior_rows(spark, "tessera.accounting.tax_lots", d)
    }
    fx_open |= {
        r["lot_id"]: r["fx_at_open"] for r in _date_rows(spark, "tessera.accounting.tax_lots", d)
    }
    fx = fx_as_of(spark, d, k)
    closures = [
        c | {"fx_at_open": fx_open.get(c["lot_id"], fx[c.get("currency", "USD")])}
        for c in _date_rows(spark, "tessera.accounting.lot_closures", d)
    ]
    entries = build_entries(
        d,
        fx,
        today,
        closures,
        _date_rows(spark, "tessera.accounting.ca_entitlements", d),
        _date_rows(spark, "tessera.accounting.accruals", d),
        settling,
        _date_rows(spark, "tessera.accounting.positions_eod", d),
        _prior_rows(spark, "tessera.accounting.positions_eod", d),
    )
    _write(spark, JOURNAL, journal_rows(d, entries), d)
    _write(spark, CASH, cash_balances(d, _prior_rows(spark, CASH, d), settling, unsettled), d)
    return entries

"""Daily reconciliation run (P05 session 3B): read inputs, match, lifecycle, write.

    make recon DATE=2026-03-16

1. Read both sides AS OF the knowledge cut-off k(D) (ADR 0013), so a re-run, today or in a year,
   sees the same inputs: fund side from accounting.positions_eod / cash_balances / ca_entitlements
   and trading.trades; counterparty side from recon.pb_positions / pb_cash / pb_transactions.
2. A counterparty with no positions or cash delivered for D is NOT reconciled: reporting every
   holding as one-sided would bury the real incident (the missing file) under fake breaks.
3. Match (positions.py, cash.py, transactions.py), then lifecycle.py against D-1's snapshot.
4. Write: recon.breaks partition D replaced atomically (Iceberg overwrite on the partition
   column); engine events MERGEd into recon.break_history on (break_id, business_date,
   to_status, actor), insert-only, so people's events are never touched and a re-run adds none.
Order dependency: D needs D-1's snapshot, so re-running a past date means re-running later ones.
"""

import json
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as func

from spark_jobs.common.bitemporal import as_of
from spark_jobs.conform.recon_external import ACCOUNTS
from spark_jobs.engines.recon.cash import CashBalance, Movement, match_balances, match_movements
from spark_jobs.engines.recon.cause_hints import SplitAction, UnsettledTrade
from spark_jobs.engines.recon.lifecycle import Event, KnownBreak, Tracked, run_lifecycle
from spark_jobs.engines.recon.model import Break, Tolerances, load_tolerances
from spark_jobs.engines.recon.positions import Holding, match_positions
from spark_jobs.engines.recon.transactions import BrokerTxn, FundTrade, match_transactions
from tessera_core.knowledge import cutoff

REPO = Path(__file__).resolve().parents[4]
TOLERANCES = REPO / "config" / "recon" / "tolerances.yaml"
ENGINE_VERSION = "recon-1.0"
BREAKS, HISTORY = "tessera.recon.breaks", "tessera.recon.break_history"
# fund book -> (counterparty, counterparty account)
BOOKS = {v["book_id"]: (v["counterparty_id"], acct) for acct, v in ACCOUNTS.items()}


def _sends(suffix: str) -> frozenset[str]:
    """Counterparties whose expected delivery includes a file kind (contracts/files)."""
    expected = yaml.safe_load(
        (REPO / "contracts" / "files" / "expected_deliveries.yaml").read_text(encoding="utf-8")
    )["counterparties"]
    return frozenset(
        c["counterparty_id"]
        for c in expected.values()
        if any(f.endswith(suffix) for f in c["files"])
    )


# What each counterparty can be reconciled on: a custodian statement has holdings and balances
# but no trades or cash movements, so comparing the fund's trades against it is pure noise.
TXN_COUNTERPARTIES = _sends("_txn")  # PB-ALPHA
MOVEMENT_COUNTERPARTIES = _sends("_cash")  # PB-ALPHA (MOV records in its cash file)


@dataclass
class Inputs:
    fx: dict[str, Decimal]
    internal_positions: list[Holding] = field(default_factory=list)
    external_positions: list[Holding] = field(default_factory=list)
    unsettled: dict[tuple[str | None, str], list[UnsettledTrade]] = field(default_factory=dict)
    splits: dict[str, list[SplitAction]] = field(default_factory=dict)
    internal_balances: list[CashBalance] = field(default_factory=list)
    external_balances: list[CashBalance] = field(default_factory=list)
    internal_movements: list[Movement] = field(default_factory=list)
    external_movements: list[Movement] = field(default_factory=list)
    fund_trades: list[FundTrade] = field(default_factory=list)
    broker_txns: list[BrokerTxn] = field(default_factory=list)
    fund_nav: Decimal | None = None


def reconcile(
    inputs: Inputs,
    tol: Tolerances,
    business_date: date,
    txn_counterparties: frozenset[str] = TXN_COUNTERPARTIES,
    movement_counterparties: frozenset[str] = MOVEMENT_COUNTERPARTIES,
) -> list[Break]:
    """All breaks for D across the counterparties that delivered positions or cash (pure; specs
    call it directly). A counterparty without them is skipped on BOTH sides: its missing delivery
    is an incident (sftp_fetch.check_deliveries), not hundreds of one-sided breaks. Transactions
    and cash movements are compared only for counterparties whose files carry them."""
    delivered = {h.counterparty_id for h in inputs.external_positions} | {
        b.counterparty_id for b in inputs.external_balances
    }

    def mine(xs: list[Any], scope: frozenset[str] | None = None) -> list[Any]:
        keep = delivered if scope is None else delivered & scope
        return [x for x in xs if x.counterparty_id in keep]

    breaks = match_positions(
        mine(inputs.internal_positions),
        inputs.external_positions,
        tol,
        inputs.fx,
        business_date,
        inputs.unsettled,
        inputs.splits,
    )
    breaks += match_balances(
        mine(inputs.internal_balances),
        inputs.external_balances,
        tol.cash_balance_abs_base,
        inputs.fx,
    )
    breaks += match_movements(
        mine(inputs.internal_movements, movement_counterparties),
        mine(inputs.external_movements, movement_counterparties),
        tol.movement_window_bd,
        inputs.fx,
        business_date,
    )[1]
    breaks += match_transactions(
        mine(inputs.fund_trades, txn_counterparties),
        mine(inputs.broker_txns, txn_counterparties),
        tol.for_class(None),
        tol.subset_cap,
        inputs.fx,
    )[1]
    return breaks


def _current(spark: SparkSession, table: str, k: datetime) -> Any:
    return as_of(spark.table(table), k)


def read_inputs(spark: SparkSession, d: date, k: datetime) -> Inputs:
    """One date's inputs, collected to the driver (hundreds of rows; ADR 0007)."""
    lit_d = func.lit(d)
    fx_rows = (
        _current(spark, "tessera.market.fx_rates", k)
        .where((func.col("base_ccy") == "USD") & (func.col("rate_date") <= lit_d))
        .groupBy("quote_ccy")
        .agg(func.max_by("rate", "rate_date").alias("rate"))
        .collect()
    )
    inputs = Inputs(fx={"USD": Decimal(1)} | {r.quote_ccy: r.rate for r in fx_rows})
    books = list(BOOKS)

    for r in (
        spark.table("tessera.accounting.positions_eod")
        .where((func.col("business_date") == lit_d) & func.col("book_id").isin(books))
        .where(func.col("quantity") != 0)
        .collect()
    ):
        cp, acct = BOOKS[r.book_id]
        inputs.internal_positions.append(
            Holding(
                cp, acct, r.book_id, r.security_id, r.security_id, r.quantity, r.price, r.currency
            )
        )
    for r in (
        _current(spark, "tessera.recon.pb_positions", k)
        .where(func.col("business_date") == lit_d)
        .collect()
    ):
        inputs.external_positions.append(
            Holding(
                r.counterparty_id,
                r.account_id,
                r.book_id,
                r.security_id,
                f"{r.ext_id_type}:{r.ext_id_value}",
                r.quantity,
                r.price,
                r.currency,
            )
        )

    trades = _current(spark, "tessera.trading.trades", k).where(
        (func.col("status") == "ACTIVE") & func.col("book_id").isin(books)
    )
    for r in trades.where(
        (func.col("trade_date") <= lit_d) & (func.col("settle_date") > lit_d)
    ).collect():
        inputs.unsettled.setdefault((r.book_id, r.security_id), []).append(
            UnsettledTrade(r.trade_id, r.signed_quantity, r.trade_date, r.settle_date)
        )
    for r in trades.where(func.col("trade_date") == lit_d).collect():
        cp, acct = BOOKS[r.book_id]
        inputs.fund_trades.append(
            FundTrade(
                r.trade_id,
                cp,
                acct,
                r.book_id,
                r.security_id,
                r.side,
                r.quantity,
                r.price,
                r.commission,
                r.trade_date,
                r.trade_currency,
                r.order_id,
            )
        )
    for r in (
        _current(spark, "tessera.recon.pb_transactions", k)
        .where(func.col("business_date") == lit_d)
        .collect()
    ):
        inputs.broker_txns.append(
            BrokerTxn(
                r.broker_ref,
                r.client_ref,
                r.counterparty_id,
                r.account_id,
                r.book_id,
                r.security_id,
                r.side,
                r.quantity,
                r.price,
                r.commission,
                r.trade_date,
                r.currency,
                r.net_amount,
            )
        )

    actions = _current(spark, "tessera.market.corporate_actions", k)
    for r in actions.where(func.col("action_type") == "SPLIT").collect():
        inputs.splits.setdefault(r.security_id, []).append(
            SplitAction(r.ca_id, r.ratio_num, r.ratio_den, r.ex_date)
        )

    for r in (
        spark.table("tessera.accounting.cash_balances")
        .where((func.col("business_date") == lit_d) & func.col("book_id").isin(books))
        .collect()
    ):
        cp, acct = BOOKS[r.book_id]
        inputs.internal_balances.append(CashBalance(cp, acct, r.book_id, r.currency, r.balance))
    cash = _current(spark, "tessera.recon.pb_cash", k).where(func.col("business_date") == lit_d)
    for r in cash.collect():
        if r.record_type == "BAL":
            inputs.external_balances.append(
                CashBalance(r.counterparty_id, r.account_id, r.book_id, r.currency, r.amount)
            )
        else:
            inputs.external_movements.append(
                Movement(
                    f"{r.account_id}|{r.reference or r.value_date}|{r.amount}",
                    r.counterparty_id,
                    r.account_id,
                    r.book_id,
                    r.currency,
                    r.amount,
                    r.value_date,
                    r.reference,
                )
            )

    # Fund-side expected movements: dividend entitlements booked on or before D (on their event
    # date) that are paid on or after D. Paid today: the broker should show it. Later: TIMING.
    pay = {r.ca_id: r.pay_date for r in actions.select("ca_id", "pay_date").collect()}
    for r in (
        spark.table("tessera.accounting.ca_entitlements")
        .where((func.col("business_date") <= lit_d) & func.col("book_id").isin(books))
        .where(func.col("kind").isin("DIVIDEND_RECEIVABLE", "MANUFACTURED_DIVIDEND_PAYABLE"))
        .collect()
    ):
        if pay.get(r.ca_id) is None or pay[r.ca_id] < d:
            continue  # no pay date known, or already paid before D (no longer expected)
        cp, acct = BOOKS[r.book_id]
        inputs.internal_movements.append(
            Movement(
                f"{r.ca_id}|{r.book_id}",
                cp,
                acct,
                r.book_id,
                r.currency,
                r.amount,
                pay[r.ca_id],
                "",
            )
        )

    navs = (
        spark.table("tessera.accounting.nav")
        .where(func.col("business_date") == lit_d)
        .groupBy("fund_id", "share_class_id")
        .agg(func.max_by("nav", "nav_version").alias("nav"))
        .collect()
    )
    inputs.fund_nav = sum((r.nav for r in navs), Decimal(0)) if navs else None
    return inputs


def _known(
    spark: SparkSession, d: date
) -> tuple[list[KnownBreak], dict[str, str], dict[str, str], list[Row]]:
    """Yesterday's snapshot, the latest terminal id per key, and the latest status per break."""
    latest_before = (
        spark.table(BREAKS)
        .where(func.col("business_date") < func.lit(d))
        .agg(func.max("business_date").alias("d"))
        .collect()
    )
    prev_date = latest_before[0].d  # an aggregate always returns one row (null if no history)
    prev_rows = (
        spark.table(BREAKS).where(func.col("business_date") == func.lit(prev_date)).collect()
        if prev_date
        else []
    )
    yesterday = [
        KnownBreak(r.break_id, r.natural_key, r.status, r.first_seen_date) for r in prev_rows
    ]
    terminal = (
        spark.table(BREAKS)
        .where(
            (func.col("business_date") < func.lit(d))
            & func.col("status").isin("RESOLVED", "AUTO_CLEARED")
        )
        .groupBy("natural_key")
        .agg(func.max_by("break_id", "business_date").alias("break_id"))
        .collect()
    )
    latest = (
        spark.table(HISTORY)
        .where(func.col("business_date") <= func.lit(d))
        .groupBy("break_id")
        .agg(func.max_by("to_status", func.struct("business_date", "event_ts")).alias("status"))
        .collect()
    )
    return (
        yesterday,
        {r.natural_key: r.break_id for r in terminal},
        {r.break_id: r.status for r in latest},
        prev_rows,
    )


def _row(t: Tracked, d: date, nav: Decimal | None, run_id: str, tol_version: str) -> dict[str, Any]:
    b = t.brk
    return {
        "business_date": d,
        "break_id": t.break_id,
        "natural_key": b.natural_key,
        "recon_type": b.recon_type,
        "break_type": b.break_type,
        "counterparty_id": b.counterparty_id,
        "account_id": b.account_id,
        "book_id": b.book_id,
        "security_id": b.security_id,
        "currency": b.currency,
        "internal_qty": b.internal_qty,
        "external_qty": b.external_qty,
        "internal_price": b.internal_price,
        "external_price": b.external_price,
        "internal_amount_local": b.internal_amount_local,
        "external_amount_local": b.external_amount_local,
        "diff_local": b.diff_local,
        "qty_effect_local": b.qty_effect_local,
        "price_effect_local": b.price_effect_local,
        "fx_rate": b.fx_rate,
        "diff_base": b.diff_base,
        "abs_diff_base": b.abs_diff_base,
        "materiality_bp": (b.abs_diff_base / nav * 10000).quantize(Decimal("0.0001"))
        if nav
        else None,
        "status": t.status,
        "first_seen_date": t.first_seen_date,
        "age_bd": t.age_bd,
        "reopened_from": t.reopened_from,
        "rule_cause_hint": b.rule_cause_hint,
        "rule_evidence": json.dumps(b.rule_evidence, sort_keys=True) if b.rule_evidence else None,
        "predicted_cause": None,
        "predicted_cause_proba": None,
        "run_id": run_id,
        "engine_version": ENGINE_VERSION,
        "tolerance_config_version": tol_version,
    }


@dataclass(frozen=True)
class RunSummary:
    breaks: int
    new: int
    cleared: int
    events_inserted: int


def run_recon(spark: SparkSession, d: date, run_id: str, k: datetime | None = None) -> RunSummary:
    from spark_jobs.engines.recon.model import business_days_between

    k = k or cutoff(d)
    tol = load_tolerances(TOLERANCES)
    inputs = read_inputs(spark, d, k)
    missing_fx = sorted(
        {h.currency for h in inputs.internal_positions + inputs.external_positions}
        - inputs.fx.keys()
    )
    if missing_fx:
        raise SystemExit(f"no FX fixing for {missing_fx} on {d}: refusing to guess a rate")
    breaks = reconcile(inputs, tol, d)
    yesterday, last_terminal, latest, prev_rows = _known(spark, d)
    tracked, cleared, events = run_lifecycle(breaks, yesterday, last_terminal, latest, d, k)

    rows = [_row(t, d, inputs.fund_nav, run_id, tol.version) for t in tracked]
    cleared_ids = {c.break_id for c in cleared}
    for r in prev_rows:  # a break cleared today appears once more, with its final status
        if r.break_id in cleared_ids:
            rows.append(
                r.asDict()
                | {
                    "business_date": d,
                    "status": "AUTO_CLEARED",
                    "run_id": run_id,
                    "age_bd": business_days_between(r.first_seen_date, d),
                }
            )
    schema = spark.table(BREAKS).schema
    frame = spark.createDataFrame(
        [tuple(r.get(f.name) for f in schema.fields) for r in rows], schema
    )
    frame.writeTo(BREAKS).overwrite(
        func.col("business_date") == func.lit(d)
    )  # atomic, even if empty

    inserted = _merge_events(spark, events)
    new = sum(1 for e in events if e.to_status == "OPEN")
    return RunSummary(len(rows), new, len(cleared), inserted)


def _merge_events(spark: SparkSession, events: list[Event]) -> int:
    if not events:
        return 0
    schema = spark.table(HISTORY).schema
    staged = spark.createDataFrame(
        [tuple(getattr(e, f.name) for f in schema.fields) for e in events], schema
    )
    staged.createOrReplaceTempView("recon_events")
    before = spark.table(HISTORY).count()
    spark.sql(f"""
        MERGE INTO {HISTORY} t USING recon_events s
        ON t.break_id = s.break_id AND t.business_date = s.business_date
           AND t.to_status = s.to_status AND t.actor = s.actor
        WHEN NOT MATCHED THEN INSERT *
    """)  # noqa: S608 (constant table name; values in a temp view)
    return spark.table(HISTORY).count() - before


def main() -> None:
    import argparse
    import uuid

    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description="Daily reconciliation")
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument(
        "--as-of-knowledge-ts",
        type=datetime.fromisoformat,
        help="read inputs as known at this UTC time (default: the cut-off k(D), ADR 0013); a "
        "replay of history ingested later needs a later time, e.g. now",
    )
    args = parser.parse_args()
    spark = build_session(Settings(), "recon")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.ansi.enabled", "true")  # decimal overflow fails loudly (§13 trap 2)
    print(f"{args.date}: {run_recon(spark, args.date, str(uuid.uuid4()), args.as_of_knowledge_ts)}")


if __name__ == "__main__":
    main()

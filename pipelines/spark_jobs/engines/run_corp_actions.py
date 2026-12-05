"""Corporate actions for one business date (P03 step 7; deep dive §4), step 1 of the engine order.

    make engines DATE=2026-03-16 STEP=corp_actions

Applies the actions with ex-date d (as of k) to the lots held at the close of d-1. Writes the
applied-actions ledger (MERGE on ca_id, book_id), the cash entitlements of d, and the gold report
of unapplied actions. The lots step applies the same pure `apply_actions` to its opening lots, so
both see the same adjusted lots; neither mutates a snapshot, so a re-run cannot apply twice.
"""

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as func

from spark_jobs.common.bitemporal import as_of
from spark_jobs.engines.core.corp_actions import Action, Adjusted, adjust
from spark_jobs.engines.core.lots import Lot, Method

ACTIONS = "tessera.market.corporate_actions"
PRICES = "tessera.market.prices_eod"
LOTS = "tessera.accounting.tax_lots"
APPLICATIONS = "tessera.accounting.corp_action_applications"
ENTITLEMENTS = "tessera.accounting.ca_entitlements"
UNAPPLIED = "tessera.ops_mart.fact_unapplied_corp_actions"


@dataclass(frozen=True)
class PositionActions:
    """One (book, security): its adjusted lots and what the actions produced."""

    book_id: str
    security_id: str
    currency: str
    actions: list[Action]
    result: Adjusted


def load_actions(spark: SparkSession, d: date, k: datetime) -> dict[str, list[Action]]:
    """security_id -> the actions with ex-date d believed at k, in ca_id order. A reverse split
    carries the post-split close of d as its cash-in-lieu price (the first source by name until
    the pricing hierarchy of session 4)."""
    closes = {
        r.security_id: r.close_price
        for r in as_of(spark.table(PRICES), k)
        .where(func.col("price_date") == func.lit(d))
        .groupBy("security_id")
        .agg(func.min_by("close_price", "source").alias("close_price"))
        .collect()
    }
    rows = as_of(spark.table(ACTIONS), k).where(func.col("ex_date") == func.lit(d)).orderBy("ca_id")
    actions: dict[str, list[Action]] = defaultdict(list)
    for r in rows.collect():
        reverse = r.ratio_num is not None and r.ratio_den is not None and r.ratio_num < r.ratio_den
        actions[r.security_id].append(
            Action(
                r.ca_id,
                r.action_type,
                r.ratio_num,
                r.ratio_den,
                r.cash_amount,
                closes.get(r.security_id) if reverse else None,
            )  # fmt: skip
        )
    return dict(actions)


def apply_actions(
    opening: list[dict[str, Any]], actions: dict[str, list[Action]], methods: dict[str, Method]
) -> tuple[list[dict[str, Any]], list[PositionActions]]:
    """Pure: opening lot rows of d-1 -> lot rows after today's actions, plus what each position's
    actions produced. Lots of securities without actions pass through unchanged."""
    by_position: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in opening:
        by_position[(row["book_id"], row["security_id"])].append(row)
    adjusted_rows, outcomes = [], []
    for (book, security), rows in sorted(by_position.items()):
        if security not in actions:
            adjusted_rows += rows
            continue
        lots = [Lot(r["lot_id"], r["open_date"], r["quantity"], r["unit_cost_local"]) for r in rows]
        result = adjust(lots, actions[security], methods[book])
        known = {r["lot_id"]: r for r in rows}
        for lot in result.lots:  # keep every other column (currency, fx_at_open) of the lot
            changed = {"quantity": lot.quantity, "unit_cost_local": lot.unit_cost}
            adjusted_rows.append(known[lot.lot_id] | changed)
        outcomes.append(
            PositionActions(book, security, rows[0]["currency"], actions[security], result)
        )
    return adjusted_rows, outcomes


def opening_lots(spark: SparkSession, d: date) -> list[dict[str, Any]]:
    """The last lot snapshot before d (the close of the previous business day)."""
    previous = spark.table(LOTS).where(func.col("business_date") < func.lit(d))
    last = previous.agg(func.max("business_date")).collect()[0][0]
    if last is None:
        return []
    return [
        r.asDict() for r in previous.where(func.col("business_date") == func.lit(last)).collect()
    ]


def run_corp_actions(spark: SparkSession, d: date, k: datetime) -> list[PositionActions]:
    from spark_jobs.engines.run_lots_positions import config

    _, outcomes = apply_actions(opening_lots(spark, d), load_actions(spark, d, k),
                                config()["lot_relief"])  # fmt: skip
    ledger, entitlements, unapplied = [], [], []
    for o in outcomes:
        reasons = dict(o.result.unapplied)
        for action in o.actions:
            reason = reasons.get(action.ca_id)
            ledger.append((action.ca_id, o.book_id, o.security_id, action.action_type, d,
                           "UNAPPLIED" if reason else "APPLIED", reason))  # fmt: skip
            if reason:
                unapplied.append((d, action.ca_id, o.book_id, o.security_id,
                                  action.action_type, reason))  # fmt: skip
        for e in o.result.entitlements:
            entitlements.append((d, e.ca_id, o.book_id, o.security_id, o.currency, e.kind,
                                 e.amount, e.realised))  # fmt: skip

    spark.createDataFrame(ledger, spark.table(APPLICATIONS).schema).createOrReplaceTempView(
        "ca_ledger_staged"
    )
    spark.sql(f"""
        MERGE INTO {APPLICATIONS} t USING ca_ledger_staged s
        ON t.ca_id = s.ca_id AND t.book_id = s.book_id
        WHEN MATCHED AND (t.status <> s.status OR t.reason IS DISTINCT FROM s.reason) THEN
          UPDATE SET t.status = s.status, t.reason = s.reason
        WHEN NOT MATCHED THEN INSERT *
    """)
    for table, rows in ((ENTITLEMENTS, entitlements), (UNAPPLIED, unapplied)):
        spark.createDataFrame(rows, spark.table(table).schema).writeTo(table).overwrite(
            func.col("business_date") == func.lit(d)
        )
    return outcomes

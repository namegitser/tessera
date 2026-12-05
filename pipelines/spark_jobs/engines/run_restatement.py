"""Restatement of a signed-off business date when late data arrives (P03 step 17; deep dive §10).

    make restate DATE=2026-03-16 [APPROVE=1]

1. The published (signed-off) NAV of d and its knowledge cut-off k_was are the as-was view.
2. The engine chain for d runs again with k = now inside an Iceberg BRANCH of every engine table
   ("write-audit-publish"): the published partitions cannot change, whatever the chain writes.
3. diff = NAV(d | now) - NAV(d | k_was); the explaining trade versions come from the bitemporal
   restatement diff (P02). Below materiality (0.5% of NAV) the published NAV stays the dealing
   NAV and the correction flows forward; above it, with approval, main is fast-forwarded to the
   branch: d gets NAV version n+1 (DRAFT -> REVIEWED -> SIGNED_OFF), and signing it off marks
   version n RESTATED. Both versions stay forever. Later dates are re-run by the operator.
4. accounting.restatements records the check; the branches are always dropped.
"""

import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import ROUND_HALF_UP, Decimal
from functools import partial
from typing import Any

from pyspark.sql import SparkSession

from spark_jobs.common.bitemporal import restatement_diff
from tessera_core.money import MONEY_CONTEXT

MATERIALITY = Decimal("0.005")  # 0.5% of NAV (P03 §10)
RESTATEMENTS = "tessera.accounting.restatements"
ENGINE_TABLES = [
    "tessera.accounting.tax_lots", "tessera.accounting.lot_closures",
    "tessera.accounting.positions_eod", "tessera.accounting.engine_exceptions",
    "tessera.accounting.corp_action_applications", "tessera.accounting.ca_entitlements",
    "tessera.accounting.accruals", "tessera.accounting.journal_entries",
    "tessera.accounting.cash_balances", "tessera.accounting.fees", "tessera.accounting.nav",
    "tessera.accounting.pnl_attribution", "tessera.ops_mart.fact_unapplied_corp_actions",
]  # fmt: skip
Step = Callable[[SparkSession, date, datetime], object]


@dataclass(frozen=True)
class Decision:
    diff: Decimal
    diff_pct: Decimal
    decision: str  # NO_CHANGE, CORRECT_FORWARD, RESTATE


def decide(nav_was: Decimal, nav_now: Decimal, materiality: Decimal = MATERIALITY) -> Decision:
    """Pure: 90.00 on 1,616,575.78 is 0.0000557 (0.0056%): far below 0.5% -> CORRECT_FORWARD."""
    diff = nav_now - nav_was
    pct = MONEY_CONTEXT.divide(diff, nav_was).quantize(Decimal("0.0000001"), rounding=ROUND_HALF_UP)
    if diff == 0:
        return Decision(diff, pct, "NO_CHANGE")
    return Decision(diff, pct, "CORRECT_FORWARD" if abs(pct) < materiality else "RESTATE")


def default_steps() -> list[Step]:
    from spark_jobs.engines.run_engines import STEPS
    from spark_jobs.engines.run_nav import run_nav

    return [
        partial(run_nav, restating=True) if name == "nav" else step for name, step in STEPS.items()
    ]


def _latest(spark: SparkSession, d: date) -> list[Any]:
    from spark_jobs.engines.run_attribution import _latest_navs

    return _latest_navs(spark, d)


@dataclass(frozen=True)
class RestatementResult:
    decision: Decision
    published: bool
    restated_nav_per_share: dict[str, Decimal]
    explaining: list[str]


def run_restatement(
    spark: SparkSession,
    d: date,
    k_now: datetime,
    approve: bool = False,
    steps: list[Step] | None = None,
) -> RestatementResult:
    was = _latest(spark, d)
    if not was or any(r.nav_status != "SIGNED_OFF" for r in was):
        raise ValueError(f"only a signed-off NAV is restated; re-run the {d} draft instead")
    # collect() returns a naive datetime in the process's LOCAL zone; astimezone() reads a naive
    # value as local time, giving the true instant (replace(tzinfo=UTC) would be off by IST).
    k_was = was[0].knowledge_cutoff.astimezone(UTC)
    branch = f"restate_{d:%Y%m%d}_{uuid.uuid4().hex[:8]}"  # a run's identity, not data
    for t in ENGINE_TABLES:
        spark.sql(f"ALTER TABLE {t} CREATE BRANCH {branch}")
    try:
        spark.conf.set("spark.wap.branch", branch)  # every write of the chain goes to the branch
        for step in steps if steps is not None else default_steps():
            step(spark, d, k_now)
        now = _latest(spark, d)
    finally:
        spark.conf.unset("spark.wap.branch")
    try:
        nav_was = sum((r.nav for r in was), Decimal(0))
        nav_now = sum((r.nav for r in now), Decimal(0))
        decision = decide(nav_was, nav_now)
        changed = restatement_diff(spark.table("tessera.trading.trades"), d, k_was)
        explaining = [
            f"{r.trade_id}:{r.version}" for r in changed.orderBy("trade_id", "version").collect()
        ]
        published = decision.decision == "RESTATE" and approve
        if published:  # main moves to the branch, table by table; fails if main moved meanwhile
            for t in ENGINE_TABLES:
                name = t.removeprefix("tessera.")
                spark.sql(f"CALL tessera.system.fast_forward('{name}', 'main', '{branch}')")
        navps = {r.share_class_id: r.nav_per_share for r in now}
        row = {
            "business_date": d,
            "original_nav_version": was[0].nav_version,
            "original_knowledge_cutoff": k_was,
            "restated_knowledge_cutoff": k_now,
            "original_nav": nav_was,
            "restated_nav": nav_now,
            "diff": decision.diff,
            "diff_pct": decision.diff_pct,
            "materiality_pct": MATERIALITY,
            "decision": "RESTATED" if published else decision.decision,
            "restated_nav_per_share": ",".join(f"{c}={v}" for c, v in sorted(navps.items())),
            "explaining_trade_versions": ",".join(explaining),
        }
        schema = spark.table(RESTATEMENTS).schema
        staged = spark.createDataFrame([tuple(row[f.name] for f in schema.fields)], schema)
        staged.createOrReplaceTempView("restatement_staged")
        spark.sql(f"""
            MERGE INTO {RESTATEMENTS} t USING restatement_staged s
            ON t.business_date = s.business_date
               AND t.restated_knowledge_cutoff = s.restated_knowledge_cutoff
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
    finally:
        for t in ENGINE_TABLES:
            spark.sql(f"ALTER TABLE {t} DROP BRANCH IF EXISTS {branch}")
    return RestatementResult(decision, published, navps, explaining)


def main() -> None:
    import argparse

    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--approve", action="store_true", help="publish if material")
    args = parser.parse_args()
    spark = build_session(Settings(), "restatement")
    spark.sparkContext.setLogLevel("WARN")
    print(run_restatement(spark, args.date, datetime.now(UTC), args.approve))


if __name__ == "__main__":
    main()

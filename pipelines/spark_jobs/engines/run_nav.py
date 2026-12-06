"""NAV, fees and share classes for one business date (P03 step 14; §8), step 6 of the engine order.

    make engines DATE=2026-03-16 STEP=nav

Fund NAV before today's class fees = market value of the valued positions + loans at par + the
ledger balances of every other balance-sheet account (cash, receivables, payables, accrued
financing, earlier fee accruals) through d. Today's P&L before class fees = that minus yesterday's
NAV (no capital activity until P10). Each class then bears its own management and performance fee
(nav.class_navs). Writes accounting.nav (DRAFT, with k and the input snapshot ids),
accounting.fees and the fee journal entries. A SIGNED_OFF NAV is never overwritten: a correction is
a restatement (session 5).
"""

from datetime import date, datetime
from decimal import Decimal
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as func

from spark_jobs.engines.core.daycount import accrual_days
from spark_jobs.engines.core.journal import posting
from spark_jobs.engines.core.nav import (
    ClassNav,
    ClassState,
    class_navs,
    daily_return,
    tolerance_flag,
)
from spark_jobs.engines.io import replace_slice
from spark_jobs.engines.run_journal import journal_rows

NAV = "tessera.accounting.nav"
FEES = "tessera.accounting.fees"
JOURNAL = "tessera.accounting.journal_entries"
POSITIONS = "tessera.accounting.positions_eod"
FEE_EVENTS = ("MGMT_FEE", "PERF_FEE")
INVESTMENT_ACCOUNTS = ("1100", "1150", "2050")  # replaced by market values (and loans at par)
LOCKED = ("SIGNED_OFF", "RESTATED")


def fund_nav_before_fees(
    positions: list[dict[str, Any]], balances: dict[str, Decimal], loans_at_par: Decimal
) -> Decimal:
    """Pure: Σ position MV + loans at par + every non-investment balance-sheet balance (debit -
    credit), e.g. cash 1,000,000 - payable 22,420 + receivables 656.94 - accrued borrow 0.33."""
    mv = sum((p["mv_base"] for p in positions if p["mv_base"] is not None), Decimal(0))
    other = sum(
        (v for a, v in balances.items() if a[0] in "12" and a not in INVESTMENT_ACCOUNTS),
        Decimal(0),
    )
    return mv + loans_at_par + other


def _balances(spark: SparkSession, d: date) -> dict[str, Decimal]:
    """Ledger balance per account through d, without today's fee entries (computed here)."""
    rows = (
        spark.table(JOURNAL)
        .where(
            (func.col("business_date") < func.lit(d))
            | (
                (func.col("business_date") == func.lit(d))
                & ~func.col("event_type").isin(*FEE_EVENTS)
            )
        )
        .groupBy("account_code")
        .agg(func.sum(func.col("debit") - func.col("credit")).alias("balance"))
        .collect()
    )
    return {r.account_code: r.balance for r in rows}


def _snapshot_ids(spark: SparkSession, tables: list[str]) -> str:
    ids = []
    for t in tables:
        latest = spark.table(f"{t}.snapshots").orderBy(func.col("committed_at").desc()).first()
        ids.append(f"{t.removeprefix('tessera.')}={latest.snapshot_id if latest else 'none'}")
    return ",".join(ids)


def _prior_state(
    spark: SparkSession, d: date, cfg: dict[str, Any]
) -> tuple[Decimal, list[ClassState], date | None]:
    """Yesterday's fund NAV and class states (latest version), or the configured opening state."""
    earlier = spark.table(NAV).where(func.col("business_date") < func.lit(d))
    last = earlier.agg(func.max("business_date")).collect()[0][0]
    classes = {c["id"]: c for c in cfg["share_classes"]}
    if last is None:
        states = [
            ClassState(
                c["id"],
                Decimal(c["opening_shares"]),
                Decimal(c["opening_navps"]),
                Decimal(c["mgmt_rate"]),
                Decimal(c["perf_rate"]),
                Decimal(c["hwm"]),
                Decimal(0),
            )
            for c in cfg["share_classes"]
        ]
        return Decimal(cfg["opening_nav"]), states, None
    rows = earlier.where(func.col("business_date") == func.lit(last)).collect()
    latest: dict[str, Any] = {}
    for r in rows:
        if r.share_class_id not in latest or r.nav_version > latest[r.share_class_id].nav_version:
            latest[r.share_class_id] = r
    perf = {
        r.share_class_id: r.accrued_balance
        for r in spark.table(FEES)
        .where((func.col("business_date") == func.lit(last)) & (func.col("fee_type") == "PERF_FEE"))
        .collect()
    }
    states = [
        ClassState(
            cid,
            r.shares_outstanding,
            r.nav_per_share,
            Decimal(classes[cid]["mgmt_rate"]),
            Decimal(classes[cid]["perf_rate"]),
            Decimal(classes[cid]["hwm"]),
            perf.get(cid) or Decimal(0),
        )
        for cid, r in sorted(latest.items())
    ]
    return sum((r.nav for r in latest.values()), Decimal(0)), states, last


def run_nav(spark: SparkSession, d: date, k: datetime, restating: bool = False) -> list[ClassNav]:
    """`restating`: inside a restatement branch, write version n+1 even though n is signed off."""
    from spark_jobs.engines.run_accruals import holidays
    from spark_jobs.engines.run_lots_positions import config

    cfg = config()
    existing = spark.table(NAV).where(func.col("business_date") == func.lit(d)).collect()
    if restating:
        version = max((r.nav_version for r in existing), default=0) + 1
    elif any(r.nav_status in LOCKED for r in existing):
        raise ValueError(f"NAV for {d} is signed off: correct it with a restatement, not a re-run")
    else:
        version = max((r.nav_version for r in existing), default=1)

    positions = [
        r.asDict()
        for r in spark.table(POSITIONS).where(func.col("business_date") == func.lit(d)).collect()
    ]
    loans = sum((Decimal(loan["principal"]) for loan in cfg["loans"]), Decimal(0))
    nav_prev, states, _ = _prior_state(spark, d, cfg)
    pre_fees = fund_nav_before_fees(positions, _balances(spark, d), loans)
    days = accrual_days(d, holidays(cfg["nav_calendar"]))
    navs = class_navs(nav_prev, pre_fees - nav_prev, states, days)

    snapshots = _snapshot_ids(spark, [POSITIONS, JOURNAL, "tessera.trading.trades"])
    prev = {s.class_id: s.navps_prev for s in states}
    nav_rows, fee_rows, entries = [], [], []
    for n, s in zip(navs, states, strict=True):
        ret = daily_return(n.nav_per_share, prev[n.class_id])
        nav_rows.append(
            (
                d,
                cfg["fund_id"],
                n.class_id,
                version,
                n.nav,
                n.shares,
                n.nav_per_share,
                ret,
                "DRAFT",
                None,
                None,
                k,
                snapshots,
                tolerance_flag(ret),
                None,
                None,
            )
        )
        fee_rows += [
            (d, n.class_id, "MGMT_FEE", n.mgmt_fee, None, None),
            (d, n.class_id, "PERF_FEE", n.perf_fee_accrual, n.perf_fee_balance, s.hwm),
        ]
        entries.append(
            (
                "FUND",
                "USD",
                posting(f"MGMT_FEE:{n.class_id}", "MGMT_FEE", [("5000", n.mgmt_fee)], "2100"),
            )
        )
        perf = posting(f"PERF_FEE:{n.class_id}", "PERF_FEE", [("5010", n.perf_fee_accrual)], "2110")
        if perf.lines:
            entries.append(("FUND", "USD", perf))

    spark.createDataFrame(nav_rows, spark.table(NAV).schema).createOrReplaceTempView("nav_staged")
    spark.sql(f"""
        MERGE INTO {NAV} t USING nav_staged s
        ON t.business_date = s.business_date AND t.fund_id = s.fund_id
           AND t.share_class_id = s.share_class_id AND t.nav_version = s.nav_version
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    spark.createDataFrame(fee_rows, spark.table(FEES).schema).writeTo(FEES).overwrite(
        func.col("business_date") == func.lit(d)
    )
    fee_events = ", ".join(f"'{e}'" for e in FEE_EVENTS)
    replace_slice(
        spark,
        JOURNAL,
        journal_rows(d, entries),
        f"t.business_date = DATE '{d}' AND t.event_type IN ({fee_events})",
        ["business_date", "entry_id", "line_no"],
    )
    return navs

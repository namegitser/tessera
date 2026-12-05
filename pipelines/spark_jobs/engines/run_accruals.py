"""Daily accruals for one business date (P03 step 11; deep dive §6), step 4 of the engine order.

    make engines DATE=2026-03-16 STEP=accruals

- LOAN_INTEREST (and PIK when the loan has a PIK rate): recomputed from the interest period's start
  on every run with the cumulative method, so a run needs no state from earlier runs, a re-run is
  identical, and a late rate-reset notice restates naturally (the reset applies from its period
  start, not from the day the notice arrived).
- BORROW_FEE: on each short's market value at the PREVIOUS close (Part 22: 24,000, not 23,500).
- DEBIT_INTEREST: on a negative cash balance at the previous close.
Days accrued by business date d: [d, next business day) on the NAV calendar (Monday 1, Friday 3).
"""

import csv
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as func

from spark_jobs.engines.core.accruals import act360, borrow_fee, cumulative_bookings, debit_interest
from spark_jobs.engines.core.daycount import accrual_days, is_business_day
from spark_jobs.engines.core.money import book

ACCRUALS = "tessera.accounting.accruals"
POSITIONS = "tessera.accounting.positions_eod"
CASH = "tessera.accounting.cash_balances"
CALENDARS = Path(__file__).resolve().parents[3] / "data" / "reference" / "calendars.csv"


def holidays(mic: str, path: Path = CALENDARS) -> set[date]:
    with path.open(encoding="utf-8") as f:
        return {date.fromisoformat(r["date"]) for r in csv.DictReader(f) if r["mic"] == mic}


def _periodic(
    loan: dict[str, Any], kind: str, rate: Decimal, period_start: date, d: date, hols: set[date]
) -> dict[str, Any]:
    """One loan's accrual of `kind` for d by the cumulative method over [period_start, d]."""
    principal = Decimal(loan["principal"])
    days_by_date, b = [], period_start
    while b <= d:
        if is_business_day(b, hols):
            days_by_date.append(accrual_days(b, hols))
        b += timedelta(days=1)
    daily = [act360(principal, rate, n) for n in days_by_date]
    return {
        "business_date": d, "instrument_id": loan["loan_id"], "book_id": loan["book_id"],
        "accrual_type": kind, "currency": loan["currency"], "base_amount": principal,
        "rate": rate, "day_count": loan["day_count"], "days": days_by_date[-1],
        "cumulative_period_amount": sum(daily, Decimal(0)),
        "booked_amount": cumulative_bookings(daily)[-1],
    }  # fmt: skip


def loan_accruals(loans: list[dict[str, Any]], d: date, hols: set[date]) -> list[dict[str, Any]]:
    """Pure: the loan interest (and PIK) bookings of business date d."""
    rows = []
    for loan in loans:
        resets = [r for r in loan["rate_resets"] if date.fromisoformat(r["period_start"]) <= d]
        if not resets or not is_business_day(d, hols):
            continue
        reset = max(resets, key=lambda r: r["period_start"])
        start = date.fromisoformat(reset["period_start"])
        rows.append(_periodic(loan, "LOAN_INTEREST", Decimal(reset["all_in_rate"]), start, d, hols))
        if Decimal(loan.get("pik_rate", "0")) > 0:
            rows.append(_periodic(loan, "PIK", Decimal(loan["pik_rate"]), start, d, hols))
    return rows


def financing_accruals(
    d: date,
    days: int,
    shorts: list[dict[str, Any]],
    cash: list[dict[str, Any]],
    borrow_default: Decimal,
    borrow_rates: dict[str, Decimal],
    debit_rate: Decimal,
) -> list[dict[str, Any]]:
    """Pure: borrow fees on prior-close short MVs; debit interest on prior-close negative cash."""
    rows = []
    for p in shorts:
        rate = borrow_rates.get(p["security_id"], borrow_default)
        rows.append({
            "business_date": d, "instrument_id": p["security_id"], "book_id": p["book_id"],
            "accrual_type": "BORROW_FEE", "currency": p["currency"], "base_amount": p["mv_local"],
            "rate": rate, "day_count": "ACT/360", "days": days, "cumulative_period_amount": None,
            "booked_amount": book(borrow_fee(p["mv_local"], rate, days)),
        })  # fmt: skip
    for c in cash:
        amount = debit_interest(c["balance"], debit_rate, days)
        if amount > 0:
            rows.append({
                "business_date": d, "instrument_id": f"CASH:{c['currency']}",
                "book_id": c["book_id"], "accrual_type": "DEBIT_INTEREST",
                "currency": c["currency"], "base_amount": c["balance"], "rate": debit_rate,
                "day_count": "ACT/360", "days": days, "cumulative_period_amount": None,
                "booked_amount": book(amount),
            })  # fmt: skip
    return rows


def _prior(spark: SparkSession, table: str, d: date) -> list[dict[str, Any]]:
    earlier = spark.table(table).where(func.col("business_date") < func.lit(d))
    last = earlier.agg(func.max("business_date")).collect()[0][0]
    if last is None:
        return []
    return [
        r.asDict() for r in earlier.where(func.col("business_date") == func.lit(last)).collect()
    ]


def run_accruals(spark: SparkSession, d: date, k: datetime) -> list[dict[str, Any]]:
    from spark_jobs.engines.run_lots_positions import config

    cfg = config()
    hols = holidays(cfg["nav_calendar"])
    shorts = [p for p in _prior(spark, POSITIONS, d)
              if p["quantity"] < 0 and p["mv_local"] is not None]  # fmt: skip
    rows = loan_accruals(cfg["loans"], d, hols) + financing_accruals(
        d,
        accrual_days(d, hols),
        shorts,
        _prior(spark, CASH, d),
        Decimal(cfg["borrow_rate_default"]),
        {s: Decimal(r) for s, r in cfg["borrow_rates"].items()},
        Decimal(cfg["debit_rate"]),
    )
    schema = spark.table(ACCRUALS).schema
    frame = spark.createDataFrame(
        [tuple(r.get(f.name) for f in schema.fields) for r in rows], schema
    )
    frame.writeTo(ACCRUALS).overwrite(func.col("business_date") == func.lit(d))
    return rows

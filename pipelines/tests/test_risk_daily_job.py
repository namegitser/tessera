"""risk_daily on a small risk_mart (P07 steps 7–8). Written before the Spark entry point."""

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

import numpy as np
import pytest
from pyspark.sql import SparkSession

from engine_fixtures import insert
from spark_jobs.marts.risk_daily import BACKTEST, VAR, run_risk_daily

DAY1, DAY2 = date(2026, 3, 16), date(2026, 3, 17)


def _weekdays(end: date, n: int) -> list[date]:
    days: list[date] = []
    d = end
    while len(days) < n:
        if d.weekday() < 5:
            days.append(d)
        d -= timedelta(days=1)
    return sorted(days)


@pytest.fixture
def mart(spark: SparkSession, tables: list[str]) -> SparkSession:
    rng = np.random.default_rng(9)
    rows: list[dict[str, Any]] = []
    for d in _weekdays(DAY2, 40):
        for sec in ("A", "C"):
            r = float(rng.normal(0, 0.01))
            if d == DAY2 and sec == "A":
                r = -0.30  # a crash on Day 2: an exception for any sane VaR
            rows.append(
                {
                    "business_date": d,
                    "security_id": sec,
                    "return_local": r,
                    "return_fx": 0.0,
                    "return_base": r,
                    "adj_factor": Decimal(1),
                    "is_filled": False,
                    "known_from": datetime(2026, 3, 18, tzinfo=UTC),
                }
            )
    insert(spark, "tessera.risk_mart.returns_daily", rows)
    exposures = [
        {
            "business_date": d,
            "book_id": book,
            "security_id": sec,
            "quantity": Decimal(1),
            "market_value_base": Decimal(mv),
        }  # fmt: skip
        for d in (DAY1, DAY2)
        for book, sec, mv in (("TSR-USLS", "A", "138000.00"), ("TSR-INEQ", "C", "23905.33"))
    ]
    insert(spark, "tessera.risk_mart.exposures_daily", exposures)
    return spark


def _rows(spark: SparkSession, table: str, d: date) -> list[dict[str, Any]]:
    got = spark.table(table).where(f"business_date = DATE '{d}'").collect()
    return sorted(
        ({k: v for k, v in r.asDict().items() if k != "computed_at"} for r in got),
        key=lambda r: (r["book_id"], r["method"]),
    )


def test_var_rows_per_book_and_fund(mart: SparkSession) -> None:
    assert run_risk_daily(mart, DAY1)["var_results"] == 9  # 2 books + FUND, 3 methods
    rows = _rows(mart, VAR, DAY1)
    assert {r["book_id"] for r in rows} == {"TSR-USLS", "TSR-INEQ", "FUND"}
    assert all(r["var_base"] > 0 and r["model_version"] for r in rows)
    assert all('"tessera.risk_mart.returns_daily"' in r["input_snapshot_ids"] for r in rows)


def test_rerun_writes_identical_rows(mart: SparkSession) -> None:
    run_risk_daily(mart, DAY1)
    first = _rows(mart, VAR, DAY1)
    run_risk_daily(mart, DAY1)
    assert _rows(mart, VAR, DAY1) == first  # same seed, same var_base to the cent


def test_day2_crash_is_an_exception_against_day1_var(mart: SparkSession) -> None:
    run_risk_daily(mart, DAY1)
    assert run_risk_daily(mart, DAY2)["backtest_results"] == 9
    usls = [r for r in _rows(mart, BACKTEST, DAY2) if r["book_id"] == "TSR-USLS"]
    assert all(r["is_exception"] for r in usls)
    assert usls[0]["clean_pnl"] == Decimal("-41400.00")  # 138,000 × −30%
    assert usls[0]["exceptions_250d"] == 1


def test_contributions_stress_and_pca_are_written(mart: SparkSession) -> None:
    counts = run_risk_daily(mart, DAY1)
    assert counts["risk_contributions"] == 2  # one position per book (FUND has no CR rows)
    assert counts["factor_returns"] == 2  # PCA_V1: two securities → PC1, PC2
    totals = {
        (r.book_id, r.scenario_id): r.pnl_base
        for r in mart.table("tessera.risk_mart.stress_results")
        .where("security_id IS NULL")
        .collect()
    }
    assert totals[("TSR-USLS", "hypo_equity_-15")] == Decimal("-20700.00")
    assert totals[("FUND", "hypo_inr_-10")] == Decimal("0.00")  # C is booked in USD here
    cr = mart.table("tessera.risk_mart.risk_contributions").where("book_id = 'TSR-USLS'").first()
    var = _rows(mart, VAR, DAY1)
    usls = next(r for r in var if r["book_id"] == "TSR-USLS" and r["method"] == "PARAMETRIC")
    assert cr is not None and float(cr.component_var) == pytest.approx(
        float(usls["var_base"]), abs=0.02
    )

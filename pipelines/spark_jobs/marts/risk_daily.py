"""risk_daily: VaR/ES, backtest, contributions, stress, PCA factors for one date (P07 §10).

    make risk-daily DATE=2026-03-17

Runs after build_risk_mart (eod_close node 11). Reads risk_mart only (ml/AGENTS.md: models read
gold), computes with tessera_risk.daily on the driver (seconds of NumPy), and replaces the date's
slice of var_results and backtest_results with one MERGE each:
1. Returns panel: return_base for every date <= d (the last 500 are used).
2. Positions: exposures_daily on d, per book, plus FUND = all books summed by security.
3. var_results: three methods per book; seed from date+book; model_version = git SHA; the input
   tables' snapshot ids, so a reviewer can re-read exactly what was used.
4. backtest_results: yesterday's VaR (previous var_results date) against today's clean P&L
   (yesterday's exposures × today's returns), with the earlier exception history.
5. risk_contributions (Euler, per book), stress_results (every scenario file per book and FUND,
   loans included), factor_returns + factor_exposures (PCA_V1). FUND_V1 waits for market caps,
   book values and sectors (not in the lakehouse yet).

A design choice: the data is read through Spark, not PyIceberg (the phase doc's suggestion), so
no second catalog client and configuration is needed; the tables are tiny either way.
"""

import json
import os
import subprocess
from collections import defaultdict
from datetime import date
from decimal import Decimal
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as func

from spark_jobs.engines.io import replace_slice
from tessera_risk.daily import (
    backtest_row,
    clean_pnl,
    contribution_rows,
    pca_rows,
    stress_rows,
    var_rows,
)
from tessera_risk.data import returns_matrix

RETURNS = "tessera.risk_mart.returns_daily"
EXPOSURES = "tessera.risk_mart.exposures_daily"
VAR = "tessera.risk_mart.var_results"
BACKTEST = "tessera.risk_mart.backtest_results"
CONTRIB = "tessera.risk_mart.risk_contributions"
STRESS = "tessera.risk_mart.stress_results"
FACTOR_RETURNS = "tessera.risk_mart.factor_returns"
FACTOR_EXPOSURES = "tessera.risk_mart.factor_exposures"
FUND = "FUND"


def model_version() -> str:
    """Git SHA of the code (TESSERA_GIT_SHA in images without .git)."""
    if sha := os.environ.get("TESSERA_GIT_SHA"):
        return sha
    try:
        out = subprocess.run(
            ["git", "rev-parse", "HEAD"],  # noqa: S607 (fixed argv)
            capture_output=True,
            text=True,
            check=True,
        )
        return out.stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def snapshot_ids(spark: SparkSession, tables: list[str]) -> str:
    ids = {}
    for t in tables:
        rows = spark.sql(
            f"SELECT snapshot_id FROM {t}.snapshots ORDER BY committed_at DESC LIMIT 1"  # noqa: S608 (table names are module constants)
        )
        first = rows.collect()
        ids[t] = first[0].snapshot_id if first else None
    return json.dumps(ids, sort_keys=True)


def positions_by_book(spark: SparkSession, d: date) -> dict[str, dict[str, Decimal]]:
    books: dict[str, dict[str, Decimal]] = defaultdict(dict)
    rows = spark.table(EXPOSURES).where(func.col("business_date") == func.lit(d)).collect()
    for r in rows:
        if r.market_value_base is None or r.asset_class == "LOAN":
            # Unvalued: already an engine exception. Loans: carried at par with no spread
            # history, so they are measured by spread-duration stress, not VaR (pitfall 15).
            continue
        books[r.book_id][r.security_id] = r.market_value_base
        books[FUND][r.security_id] = (
            books[FUND].get(r.security_id, Decimal(0)) + r.market_value_base
        )
    return dict(books)


def run_risk_daily(spark: SparkSession, d: date) -> dict[str, int]:
    on_or_before = func.col("business_date") <= func.lit(d)
    rows = (
        spark.table(RETURNS)
        .where(on_or_before)
        .select("business_date", "security_id", "return_base")
    )
    data = [(r.business_date.isoformat(), r.security_id, r.return_base) for r in rows.collect()]
    dates, ids, matrix = returns_matrix(data)
    today = positions_by_book(spark, d)
    version, snapshots = model_version(), snapshot_ids(spark, [RETURNS, EXPOSURES])
    var_out = [
        row
        for book, positions in sorted(today.items())
        for row in var_rows(
            d, book, positions, matrix, ids, model_version=version, input_snapshot_ids=snapshots
        )  # fmt: skip
    ]
    slice_sql = f"t.business_date = DATE '{d}'"
    replace_slice(spark, VAR, var_out, slice_sql, ["business_date", "book_id", "method"])
    backtests = backtest_rows(spark, d, dates, ids, matrix)
    replace_slice(spark, BACKTEST, backtests, slice_sql, ["business_date", "book_id", "method"])
    contributions = [
        row
        for book, positions in sorted(today.items())
        if book != FUND
        for row in contribution_rows(d, book, positions, matrix, ids)
    ]
    replace_slice(
        spark, CONTRIB, contributions, slice_sql, ["business_date", "book_id", "security_id"]
    )
    exposure_rows = [
        r.asDict()
        for r in spark.table(EXPOSURES).where(func.col("business_date") == func.lit(d)).collect()
    ]
    by_book: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for e in exposure_rows:
        by_book[e["book_id"]].append(e)
        by_book[FUND].append(e)
    stress = [
        row
        for book, rows in sorted(by_book.items())
        for row in stress_rows(d, book, rows, dates, matrix, ids)
    ]
    replace_slice(
        spark, STRESS, stress, slice_sql, ["business_date", "book_id", "scenario_id", "security_id"]
    )
    factors, factor_exposures = pca_rows(d, matrix, ids, today)
    replace_slice(spark, FACTOR_RETURNS, factors, slice_sql, ["business_date", "model", "factor"])
    replace_slice(
        spark,
        FACTOR_EXPOSURES,
        factor_exposures,
        slice_sql,
        ["business_date", "book_id", "model", "factor"],
    )
    return {
        "var_results": len(var_out),
        "backtest_results": len(backtests),
        "risk_contributions": len(contributions),
        "stress_results": len(stress),
        "factor_returns": len(factors),
        "factor_exposures": len(factor_exposures),
    }


def backtest_rows(
    spark: SparkSession, d: date, dates: list[str], ids: list[str], matrix: Any
) -> list[dict[str, Any]]:
    """Yesterday's VaR per (book, method) against today's clean P&L on yesterday's exposures."""
    earlier = spark.table(VAR).where(func.col("business_date") < func.lit(d))
    prev = earlier.agg(func.max("business_date")).first()
    prev_date = prev[0] if prev else None
    if prev_date is None or d.isoformat() not in dates:
        return []
    todays = dict(zip(ids, matrix[dates.index(d.isoformat())], strict=True))
    returns = {s: float(r) for s, r in todays.items() if r == r}  # r == r drops NaN
    opening = positions_by_book(spark, prev_date)
    var_prev = {
        (r.book_id, r.method): r.var_base
        for r in earlier.where(func.col("business_date") == func.lit(prev_date)).collect()
    }
    history: dict[tuple[str, str], list[int]] = defaultdict(list)
    for r in (
        spark.table(BACKTEST)
        .where((func.col("business_date") < func.lit(d)) & func.col("is_exception").isNotNull())
        .orderBy("business_date")
        .collect()
    ):
        history[(r.book_id, r.method)].append(int(r.is_exception))
    out = []
    for (book, method), var in sorted(var_prev.items()):
        pnl = clean_pnl(opening.get(book, {}), returns)
        out.append(backtest_row(d, book, method, var, pnl, history[(book, method)]))
    return out


def main() -> None:
    import argparse

    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description="risk_mart VaR/ES and backtest for a date")
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    spark = build_session(Settings(), "risk_daily")
    spark.sparkContext.setLogLevel("WARN")
    print(f"{args.date}: {run_risk_daily(spark, args.date)}")


if __name__ == "__main__":
    main()

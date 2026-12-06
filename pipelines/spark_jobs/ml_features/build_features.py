"""ml_features break, price and borrower tables for one date, point-in-time (P08 steps 4–5, 7).

    make ml-features DATE=2026-03-17

Every source is read as known at k(D) = D+1 07:00 IST (ADR 0013): bitemporal tables through
`as_of`, recon.break_history by event time, risk_mart returns by known_from, earlier recon output by
business date (it was written before k(D)). Rows that arrive later are invisible, so re-running a
date gives the same partition: point-in-time correctness and idempotency from one design (P08 §1).
The feature arithmetic lives in tessera_features (one function per feature, shared with Phase 09);
this job only gathers each row's inputs and writes one as_of_date partition.
"""

import csv
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from statistics import median
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as func

from spark_jobs.common.bitemporal import as_of
from tessera_features.asof import CLOSED_STATUSES, cutoff, status_at
from tessera_features.borrower_features import Financials, borrower_features
from tessera_features.break_features import BreakContext, BreakRow, break_features
from tessera_features.price_features import WINDOW_52W, PriceHistory, price_features

BREAKS = "tessera.recon.breaks"
HISTORY = "tessera.recon.break_history"
TRADES = "tessera.trading.trades"
CORP_ACTIONS = "tessera.market.corporate_actions"
SECURITIES = "tessera.reference.securities"
PRICES = "tessera.market.prices_eod"
RETURNS = "tessera.risk_mart.returns_daily"
EXPOSURES = "tessera.risk_mart.exposures_daily"
FINANCIALS = "tessera.credit.borrower_financials"
RATES = "tessera.market.interest_rates"
OUT_BREAKS = "tessera.ml_features.break_features"
OUT_PRICES = "tessera.ml_features.price_anomaly_features"
OUT_BORROWERS = "tessera.ml_features.borrower_features"
LOAN_TERMS = Path(__file__).resolve().parents[3] / "data" / "seeds" / "loans_TSR-PCRD.csv"
HISTORY_DAYS = 380  # calendar days that cover 252 trading days plus the 60-business-day window


def previous_business_day(d: date) -> date:
    p = d - timedelta(days=1)
    while p.weekday() >= 5:
        p -= timedelta(days=1)
    return p


def _write(spark: SparkSession, table: str, rows: list[dict[str, Any]], d: date) -> int:
    schema = spark.table(table).schema
    frame = spark.createDataFrame(
        [tuple(r.get(f.name) for f in schema.fields) for r in rows], schema
    )
    frame.writeTo(table).overwrite(func.col("as_of_date") == d)
    return len(rows)


def _securities(spark: SparkSession, d: date) -> dict[str, Any]:
    on = func.lit(d).cast("date")
    valid = (func.col("valid_from") <= on) & (
        func.col("valid_to").isNull() | (func.col("valid_to") > on)
    )
    return {r.security_id: r for r in spark.table(SECURITIES).where(valid).collect()}


def break_rows(spark: SparkSession, d: date, k: datetime, now: datetime) -> list[dict[str, Any]]:
    breaks = spark.table(BREAKS).where(func.col("business_date") == d).collect()
    if not breaks:
        return []
    securities = _securities(spark, d)
    last_trade = {
        (r.book_id, r.security_id): r.last
        for r in as_of(spark.table(TRADES), k)
        .where(func.col("trade_date") <= d)
        .groupBy("book_id", "security_id")
        .agg(func.max("trade_date").alias("last"))
        .collect()
    }
    ca_dates: dict[str, list[date]] = defaultdict(list)
    for r in (
        as_of(spark.table(CORP_ACTIONS), k)
        .where(func.col("ex_date").between(d - timedelta(days=10), d + timedelta(days=10)))
        .collect()
    ):
        ca_dates[r.security_id].append(r.ex_date)
    earlier = (
        spark.table(BREAKS)
        .where(
            (func.col("business_date") < d)
            & (func.col("business_date") >= d - timedelta(days=HISTORY_DAYS))
        )
        .select("business_date", "security_id", "natural_key", "break_id")
        .collect()
    )
    prior: dict[str, list[date]] = defaultdict(list)
    for r in earlier:
        if r.security_id is not None:
            prior[r.security_id].append(r.business_date)
    prev = previous_business_day(d)
    yesterday = {r.natural_key: r.break_id for r in earlier if r.business_date == prev}
    events: dict[str, list[tuple[datetime, str]]] = defaultdict(list)
    for r in (
        spark.table(HISTORY)
        .where(func.col("break_id").isin(list(yesterday.values()) or [""]))
        .collect()
    ):
        events[r.break_id].append((r.event_ts.astimezone(UTC), r.to_status))

    rows = []
    for b in breaks:
        row = BreakRow(**{f: getattr(b, f) for f in BreakRow.__dataclass_fields__})
        sec = securities.get(b.security_id)
        prev_id = yesterday.get(b.natural_key)
        ctx = BreakContext(
            security_type=None if sec is None else sec.asset_class,
            last_trade_date=last_trade.get((b.book_id, b.security_id)),
            ca_ex_dates=ca_dates.get(b.security_id, []),
            prior_break_dates=prior.get(b.security_id, []),
            # A row for yesterday means recon opened it; it counts unless closed by yesterday's k.
            open_yesterday=prev_id is not None
            and status_at(events[prev_id], cutoff(prev)) not in CLOSED_STATUSES,
        )
        rows.append(
            {
                "break_id": b.break_id,
                "as_of_date": d,
                "as_of_ts": k,
                "book_id": b.book_id,
                "security_id": b.security_id,
                "counterparty_id": b.counterparty_id,
                **break_features(row, ctx),
                "_computed_at": now,
            }
        )
    return rows


def price_rows(spark: SparkSession, d: date, k: datetime, now: datetime) -> list[dict[str, Any]]:
    start = d - timedelta(days=HISTORY_DAYS)
    returns = (
        spark.table(RETURNS)
        .where(
            (func.col("business_date").between(start, d)) & (func.col("known_from") <= func.lit(k))
        )
        .orderBy("business_date")
        .collect()
    )
    today = {r.security_id: r for r in returns if r.business_date == d}
    if not today:
        return []
    ret_hist: dict[str, list[float]] = defaultdict(list)
    for r in returns:
        if r.return_local is not None:
            ret_hist[r.security_id].append(r.return_local)
    closes: dict[tuple[str, str], list[tuple[date, Decimal]]] = defaultdict(list)
    for r in (
        as_of(spark.table(PRICES), k).where(func.col("price_date").between(start, d)).collect()
    ):
        closes[(r.security_id, r.source)].append((r.price_date, r.close_price))
    ca_today = {
        r.security_id
        for r in as_of(spark.table(CORP_ACTIONS), k).where(func.col("ex_date") == d).collect()
    }
    securities = _securities(spark, d)
    beta = {
        r.security_id: r.beta_mkt
        for r in spark.table(EXPOSURES).where(func.col("business_date") == d).collect()
        if r.beta_mkt is not None
    }
    ret_today = {s: r.return_local for s, r in today.items() if r.return_local is not None}

    def peers(sid: str, attr: str) -> list[float]:
        mine = getattr(securities.get(sid), attr, None)
        return [
            v
            for s, v in ret_today.items()
            if s != sid and getattr(securities.get(s), attr, None) == mine
        ]

    rows = []
    for sid, r in sorted(today.items()):
        primary = sorted(closes.get((sid, r.price_source), []))[-(WINDOW_52W + 1) :]
        if not primary or primary[-1][0] != d:
            continue  # no close of its own for D (filled day): nothing to judge
        second = [
            c
            for (s, src), cs in closes.items()
            if s == sid and src != r.price_source
            for c in cs
            if c[0] == d
        ]
        sector, market = peers(sid, "sector"), peers(sid, "currency")
        h = PriceHistory(
            closes=[c for _, c in primary],
            returns=ret_hist[sid][-(WINDOW_52W + 1) :],
            secondary_close=second[0][1] if second else None,
            ca_today=sid in ca_today,
        )
        f = price_features(
            h,
            median(sector) if sector else None,
            beta.get(sid),
            sum(market) / len(market) if market else None,
        )
        rows.append({"security_id": sid, "as_of_date": d, "as_of_ts": k, **f, "_computed_at": now})
    return rows


def loan_terms() -> dict[str, tuple[Decimal, str]]:
    """Principal and reference rate per loan: static contract terms, not knowledge-timed."""
    if not LOAN_TERMS.exists():
        return {}
    with LOAN_TERMS.open() as fh:
        return {
            r["loan_id"]: (Decimal(r["principal"]), r["reference_rate"]) for r in csv.DictReader(fh)
        }


def borrower_rows(spark: SparkSession, d: date, k: datetime, now: datetime) -> list[dict[str, Any]]:
    fins: dict[str, list[Any]] = defaultdict(list)
    for r in as_of(spark.table(FINANCIALS), k).where(func.col("period_end") <= d).collect():
        fins[r.loan_id].append(r)
    if not fins:
        return []
    rates: dict[str, list[tuple[date, Decimal]]] = defaultdict(list)
    for r in as_of(spark.table(RATES), k).where(func.col("rate_date") <= d).collect():
        rates[r.rate_name].append((r.rate_date, r.rate))
    terms = loan_terms()
    rows = []
    for loan_id, history in sorted(fins.items()):
        history.sort(key=lambda r: r.period_end)
        principal, ref = terms.get(loan_id, (None, None))
        series = sorted(rates.get(ref or "", []))
        change = series[-1][1] - series[-2][1] if len(series) > 1 else None
        f = borrower_features(
            [
                Financials(
                    r.period_end,
                    r.total_debt,
                    r.ebitda_ltm,
                    r.interest_expense,
                    r.cash,
                    r.revenue,
                    r.leverage_limit,
                    r.interest_cover_limit,
                )
                for r in history
            ],
            principal=principal,
            rate_change=change,
        )
        rows.append(
            {
                "borrower_id": history[-1].borrower_id,
                "loan_id": loan_id,
                "as_of_date": d,
                "as_of_ts": k,
                "sector": None,
                **f,
                "_computed_at": now,
            }
        )
    return rows


def run(spark: SparkSession, d: date, known_at: datetime | None = None) -> dict[str, int]:
    """known_at overrides k(D) for replays of history ingested later (same as make risk-mart AS_OF);
    as_of_ts records the knowledge time actually used."""
    k, now = known_at or cutoff(d), datetime.now(UTC)
    return {
        "break_features": _write(spark, OUT_BREAKS, break_rows(spark, d, k, now), d),
        "price_anomaly_features": _write(spark, OUT_PRICES, price_rows(spark, d, k, now), d),
        "borrower_features": _write(spark, OUT_BORROWERS, borrower_rows(spark, d, k, now), d),
    }


def main() -> None:
    import argparse

    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description="ml_features tables for a date (point-in-time)")
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument(
        "--as-of-knowledge-ts",
        type=datetime.fromisoformat,
        help="read inputs as known at this UTC time (default k(D), ADR 0013); a replay of history "
        "ingested later needs a later time",
    )
    args = parser.parse_args()
    spark = build_session(Settings(), "ml_features")
    print(f"{args.date}: {run(spark, args.date, args.as_of_knowledge_ts)}")


if __name__ == "__main__":
    main()

"""risk_mart.returns_daily and exposures_daily for one business date (P07 step 3; deep dive §1).

    make risk-mart DATE=2026-03-16 [AS_OF=2026-12-06T00:00:00+00:00] [REBUILD=1]

1. Closes from market.prices_eod as believed at k (bitemporal), one per security and day: the
   first source of the pricing hierarchy (engines config `price_sources`) that has a close.
2. Splits and dividends from market.corporate_actions (as of k) → total returns with a cumulative
   adjustment factor (tessera_risk.returns, exact Decimal).
3. Union US+India calendar from data/reference/calendars.csv; holidays and stale days filled with 0
   and flagged. FX returns from market.fx_rates (local per USD, latest rate dated <= day).
4. Exposures: accounting.positions_eod for d (shorts negative) + reference.securities valid on d.
5. Write d's slice (or every date <= d with --rebuild, needed after a corporate-action correction,
   because adjustment factors change history) with one MERGE per table: the tables are partitioned
   by month, so a filter on one day cannot replace whole files (engines.io.replace_slice).

Returns are DOUBLE (statistics) and converted from Decimal exactly once, here, when writing
(ADR 0018); adj_factor stays DECIMAL(38,10), rounded once to 10 places.
"""

from collections import defaultdict
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import SparkSession
from pyspark.sql import functions as func

from spark_jobs.common.bitemporal import as_of
from spark_jobs.engines.io import replace_slice
from spark_jobs.engines.run_accruals import holidays
from spark_jobs.engines.run_lots_positions import config
from tessera_risk.credit import annuity_factor
from tessera_risk.returns import (
    Close,
    base_return,
    fx_returns,
    security_returns,
    union_calendar,
)

PRICES = "tessera.market.prices_eod"
FX = "tessera.market.fx_rates"
CORP_ACTIONS = "tessera.market.corporate_actions"
SECURITIES = "tessera.reference.securities"
POSITIONS = "tessera.accounting.positions_eod"
RETURNS = "tessera.risk_mart.returns_daily"
EXPOSURES = "tessera.risk_mart.exposures_daily"
# Which exchange calendar a currency's securities trade on (Nasdaq shares NYSE's holidays).
MARKET_OF_CURRENCY = {"USD": "XNYS", "INR": "XNSE"}
FACTOR_PLACES = Decimal("1E-10")
RISK_CONFIG = Path(__file__).resolve().parents[3] / "ml" / "risk" / "config.yaml"


def remaining_periods(d: date, maturity: date, per_year: int) -> int:
    """Payment dates left after d, counting back from maturity in steps of 12/per_year months."""
    step, n, months = 12 // per_year, 0, 0
    while True:
        total = maturity.year * 12 + maturity.month - 1 - months
        pay = date(total // 12, total % 12 + 1, min(maturity.day, 28))
        if pay <= d:
            return n
        n, months = n + 1, months + step


def loan_rows(d: date) -> list[dict[str, Any]]:
    """exposures_daily rows for the private loans (engine config + risk terms), carried at par.

    Spread duration = annuity factor at today's all-in rate over the remaining payments."""
    terms = yaml.safe_load(RISK_CONFIG.read_text(encoding="utf-8"))["loan_terms"]
    rows = []
    for loan in config()["loans"]:
        resets = [r for r in loan["rate_resets"] if date.fromisoformat(r["period_start"]) <= d]
        term = terms.get(loan["loan_id"])
        if not resets or term is None:
            continue
        rate = float(max(resets, key=lambda r: r["period_start"])["all_in_rate"])
        per_year = int(term["payments_per_year"])
        n = remaining_periods(d, term["maturity"], per_year)
        principal = Decimal(loan["principal"])
        rows.append({
            "business_date": d, "book_id": loan["book_id"], "security_id": loan["loan_id"],
            "quantity": principal, "market_value_local": principal,
            "market_value_base": principal, "currency": loan["currency"], "asset_class": "LOAN",
            "spread_duration": annuity_factor(rate, n, 1 / per_year),
            "principal_outstanding": principal, "undrawn_commitment": Decimal(term["undrawn"]),
        })  # fmt: skip
    return rows


def chosen_closes(
    prices: list[dict[str, Any]], order: dict[str, list[str]]
) -> dict[str, dict[date, Close]]:
    """security → day → the close of the first hierarchy source that has one (pure)."""
    best: dict[tuple[str, date], tuple[int, Close]] = {}
    for p in prices:
        sources = order.get(p["currency"], [])
        if p["source"] not in sources:
            continue
        rank = sources.index(p["source"])
        key = (p["security_id"], p["price_date"])
        if key not in best or rank < best[key][0]:
            best[key] = (rank, Close(p["close_price"], p["source"], p["known_from"]))
    out: dict[str, dict[date, Close]] = defaultdict(dict)
    for (sec, d), (_, c) in best.items():
        out[sec][d] = c
    return out


def return_rows(
    closes: dict[str, dict[date, Close]],
    currency: dict[str, str],
    splits: dict[str, dict[date, Decimal]],
    dividends: dict[str, dict[date, Decimal]],
    fx_rates: dict[str, dict[date, Decimal]],
    closed: dict[str, set[date]],
    first: date,
    d: date,
) -> list[dict[str, Any]]:
    """Every security's returns_daily rows for dates <= d (pure). A non-USD day without an FX
    return is left out, never valued at a defaulted rate."""
    calendar = union_calendar(first, d, closed)
    fx = {ccy: fx_returns(calendar, rates) for ccy, rates in fx_rates.items()}
    rows = []
    for sec, by_day in sorted(closes.items()):
        ccy = currency[sec]
        hols = closed.get(MARKET_OF_CURRENCY.get(ccy, ""), set())
        series = security_returns(
            calendar, by_day, splits.get(sec, {}), dividends.get(sec, {}), hols
        )
        for r in series:
            r_fx = Decimal(0) if ccy == "USD" else fx.get(ccy, {}).get(r.business_date)
            if r_fx is None:
                continue
            r_base = base_return(r.return_local, r_fx)
            rows.append(
                {
                    "business_date": r.business_date,
                    "security_id": sec,
                    "return_local": float(r.return_local),  # the Decimal → DOUBLE boundary
                    "return_fx": float(r_fx),
                    "return_base": float(r_base),
                    "adj_factor": r.adj_factor.quantize(FACTOR_PLACES, rounding=ROUND_HALF_UP),
                    "price_source": r.price_source,
                    "price_quality": r.price_quality,
                    "is_filled": r.is_filled,
                    "known_from": r.known_from,
                }
            )
    return rows


def _collect(spark: SparkSession, table: str, k: datetime, where: Any) -> list[dict[str, Any]]:
    return [r.asDict() for r in as_of(spark.table(table), k).where(where).collect()]


def build_returns(spark: SparkSession, d: date, k: datetime) -> list[dict[str, Any]]:
    prices = _collect(spark, PRICES, k, func.col("price_date") <= func.lit(d))
    if not prices:
        return []
    closes = chosen_closes(prices, config()["price_sources"])
    currency = {p["security_id"]: p["currency"] for p in prices}
    splits: dict[str, dict[date, Decimal]] = defaultdict(dict)
    dividends: dict[str, dict[date, Decimal]] = defaultdict(dict)
    for ca in _collect(spark, CORP_ACTIONS, k, func.col("ex_date") <= func.lit(d)):
        if ca["action_type"] == "SPLIT":
            splits[ca["security_id"]][ca["ex_date"]] = ca["ratio_num"] / ca["ratio_den"]
        elif ca["action_type"] == "DIVIDEND":
            dividends[ca["security_id"]][ca["ex_date"]] = ca["cash_amount"]
    fx_rates: dict[str, dict[date, Decimal]] = defaultdict(dict)
    usd_rates = (func.col("base_ccy") == "USD") & (func.col("rate_date") <= func.lit(d))
    for fx in _collect(spark, FX, k, usd_rates):
        fx_rates[fx["quote_ccy"]][fx["rate_date"]] = fx["rate"]
    closed = {mic: holidays(mic) for mic in sorted(set(MARKET_OF_CURRENCY.values()))}
    first = min(p["price_date"] for p in prices)
    return return_rows(closes, currency, splits, dividends, fx_rates, closed, first, d)


def build_exposures(spark: SparkSession, d: date) -> list[dict[str, Any]]:
    on = func.lit(d)
    valid = (func.col("valid_from") <= on) & (
        func.col("valid_to").isNull() | (func.col("valid_to") > on)
    )
    refs = (
        spark.table(SECURITIES)
        .where(valid)
        .select("security_id", "asset_class", "sector", "country")
    )
    positions = spark.table(POSITIONS).where(func.col("business_date") == on)
    frame = positions.join(refs, "security_id", "left").select(
        "business_date",
        "book_id",
        "security_id",
        "quantity",
        func.col("mv_local").alias("market_value_local"),
        func.col("mv_base").alias("market_value_base"),
        "currency",
        "asset_class",
        "sector",
        "country",
    )
    rows = [r.asDict() for r in frame.collect()]  # a day's positions: a few hundred rows
    held = {(r["book_id"], r["security_id"]) for r in rows}
    return rows + [r for r in loan_rows(d) if (r["book_id"], r["security_id"]) not in held]


def build_risk_mart(
    spark: SparkSession, d: date, k: datetime, rebuild: bool = False
) -> dict[str, int]:
    returns = build_returns(spark, d, k)
    written = returns if rebuild else [r for r in returns if r["business_date"] == d]
    days = f"t.business_date <= DATE '{d}'" if rebuild else f"t.business_date = DATE '{d}'"
    replace_slice(spark, RETURNS, written, days, ["business_date", "security_id"])
    exposures = build_exposures(spark, d)
    replace_slice(
        spark,
        EXPOSURES,
        exposures,
        f"t.business_date = DATE '{d}'",
        ["business_date", "book_id", "security_id"],
    )
    return {"returns_daily": len(written), "exposures_daily": len(exposures)}


def main() -> None:
    import argparse

    from spark_jobs.common.spark_session import build_session
    from tessera_core.knowledge import cutoff
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description="risk_mart returns and exposures for a date")
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument(
        "--as-of-knowledge-ts",
        type=datetime.fromisoformat,
        help="read inputs as known at this UTC time (default k(D), ADR 0013); a replay of history "
        "ingested later needs a later time",
    )
    parser.add_argument("--rebuild", action="store_true", help="rewrite every date <= --date")
    args = parser.parse_args()
    spark = build_session(Settings(), "build_risk_mart")
    spark.sparkContext.setLogLevel("WARN")
    k = args.as_of_knowledge_ts or cutoff(args.date)
    print(
        f"{args.date} (as of {k.isoformat()}): {build_risk_mart(spark, args.date, k, args.rebuild)}"
    )


if __name__ == "__main__":
    main()

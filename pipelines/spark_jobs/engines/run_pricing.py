"""Pricing hierarchy and valuation for one business date (P03 step 14; §8 step 1), step 3.

    make engines DATE=2026-03-16 STEP=pricing

Fills the valuation columns of accounting.positions_eod for d: the chosen price with its source and
quality (OK, STALE:<n>d, MANUAL, MISSING), today's FX, mv_local, mv_base (booked) and
unrealised_base = mv_base - cost_base. A position without a price stays unvalued and is listed in
accounting.engine_exceptions (it must reach the NAV pack, never be valued at zero).
"""

from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as func

from spark_jobs.common.bitemporal import as_of
from spark_jobs.engines.core.fx import to_base
from spark_jobs.engines.core.money import book
from spark_jobs.engines.core.pricing import MANUAL, Candidate, choose_price
from spark_jobs.engines.io import replace_slice
from tessera_core.money import MONEY_CONTEXT

POSITIONS = "tessera.accounting.positions_eod"
PRICES = "tessera.market.prices_eod"
OVERRIDES = "tessera.market.price_overrides"
EXCEPTIONS = "tessera.accounting.engine_exceptions"


def value_positions(
    positions: list[dict[str, Any]],
    candidates: dict[str, list[Candidate]],
    fx: dict[str, Decimal],
    sources: dict[str, list[str]],
    d: date,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Pure: positions (quantity, cost) -> valued positions, plus exceptions for missing prices."""
    valued, exceptions = [], []
    for p in positions:
        price, source, quality = choose_price(
            candidates.get(p["security_id"], []), d, sources.get(p["currency"], [])
        )
        row = p | {
            "price": price,
            "price_source": source,
            "price_quality": quality,
            "fx_rate": fx.get(p["currency"]),
        }
        if price is None or row["fx_rate"] is None:
            exceptions.append(
                {
                    "business_date": d,
                    "engine": "pricing",
                    "book_id": p["book_id"],
                    "security_id": p["security_id"],
                    "ref_id": None,
                    "reason": "no valid price" if price is None else "no FX rate",
                }
            )
            row |= {"mv_local": None, "mv_base": None, "unrealised_base": None}
        else:
            mv_local = MONEY_CONTEXT.multiply(p["quantity"], price)
            mv_base = book(to_base(mv_local, row["fx_rate"]))
            row |= {
                "mv_local": mv_local,
                "mv_base": mv_base,
                "unrealised_base": mv_base - book(p["cost_base"]),
            }
        valued.append(row)
    return valued, exceptions


def price_candidates(
    spark: SparkSession, d: date, k: datetime, securities: list[str], max_stale_days: int
) -> dict[str, list[Candidate]]:
    """Vendor closes from the last `max_stale_days` (believed at k) and approved manual prices."""
    candidates: dict[str, list[Candidate]] = {s: [] for s in securities}
    if not securities:
        return candidates
    oldest = d - timedelta(days=max_stale_days)
    vendor = as_of(spark.table(PRICES), k).where(
        func.col("security_id").isin(securities)
        & func.col("price_date").between(func.lit(oldest), func.lit(d))
    )
    for r in vendor.collect():
        candidates[r.security_id].append(Candidate(r.source, r.price_date, r.close_price))
    manual = spark.table(OVERRIDES).where(
        func.col("security_id").isin(securities) & (func.col("price_date") == func.lit(d))
    )
    for r in manual.collect():
        candidates[r.security_id].append(Candidate(MANUAL, r.price_date, r.price))
    return candidates


def run_pricing(spark: SparkSession, d: date, k: datetime) -> list[dict[str, Any]]:
    from spark_jobs.engines.run_lots_positions import config, fx_as_of

    cfg = config()
    positions = [
        r.asDict()
        for r in spark.table(POSITIONS).where(func.col("business_date") == func.lit(d)).collect()
    ]
    held = sorted({p["security_id"] for p in positions})
    candidates = price_candidates(spark, d, k, held, int(cfg["max_stale_days"]))
    valued, exceptions = value_positions(
        positions, candidates, fx_as_of(spark, d, k), cfg["price_sources"], d
    )
    schema = spark.table(POSITIONS).schema
    frame = spark.createDataFrame(
        [tuple(r.get(f.name) for f in schema.fields) for r in valued], schema
    )
    frame.writeTo(POSITIONS).overwrite(func.col("business_date") == func.lit(d))  # a partition
    replace_slice(
        spark,
        EXCEPTIONS,
        exceptions,
        f"t.business_date = DATE '{d}' AND t.engine = 'pricing'",
        ["business_date", "engine", "book_id", "security_id", "ref_id", "reason"],
    )
    return valued

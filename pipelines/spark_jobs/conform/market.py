"""Bronze -> silver market data for one business date, bitemporal (P02 step 8; deep dive §6).

Each job reads that date's bronze rows (strings), casts with explicit rules, resolves vendor
identifiers to security_id AS OF the date, rejects what cannot be cast (counted in
meta.dq_results), and writes through bitemporal_merge: a re-run inserts nothing, a vendor
correction becomes a new known version.
"""

import hashlib
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation
from fractions import Fraction

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as func

from spark_jobs.common.bitemporal import bitemporal_merge
from spark_jobs.common.dq import record_check

XREF = "tessera.reference.security_xref"
FX_SERIES = {"DEXINUS": ("USD", "INR")}  # FRED DEXINUS = Indian rupees per 1 US dollar
US_MICS = ("XNYS", "XNAS")


@dataclass(frozen=True)
class ConformResult:
    inserted: int
    closed: int
    rejected: int  # rows that could not be cast or failed a check (recorded in meta.dq_results)


def _bronze(spark: SparkSession, table: str, source: str, business_date: date) -> DataFrame:
    return spark.table(f"tessera.bronze.{table}").where(
        (func.col("_source") == source) & (func.col("_business_date") == func.lit(business_date))
    )


def _xref_on(spark: SparkSession, id_type: str, business_date: date) -> DataFrame:
    """Identifiers valid on the date: valid_from <= d < valid_to (half-open; null = still valid)."""
    d = func.lit(business_date)
    return (
        spark.table(XREF)
        .where(
            (func.col("id_type") == id_type)
            & (func.col("valid_from") <= d)
            & (func.col("valid_to").isNull() | (d < func.col("valid_to")))
        )
        .select("id_value", "mic", "security_id")
    )


def _finish(
    spark: SparkSession,
    table: str,
    staged: DataFrame,
    keys: list[str],
    values: list[str],
    business_date: date,
    check: str,
    rejected: list[str],
) -> ConformResult:
    record_check(spark, business_date, check, table, rejected)
    counts = bitemporal_merge(spark, table, staged, keys, values)
    return ConformResult(counts.inserted, counts.closed, len(rejected))


def conform_prices(spark: SparkSession, business_date: date) -> ConformResult:
    """US closes (yfinance) and Indian closes (NSE) -> market.prices_eod, every source kept."""
    # US: Yahoo's numbers are floats written as text (252.82000732421875). Round ONCE to cents,
    # half-even (bround), as P01 did: US equities above $1 trade in whole cents.
    us = (
        _bronze(spark, "vendor_prices_us", "yfinance.us_eod", business_date)
        .alias("b")
        .join(
            _xref_on(spark, "TICKER", business_date)
            .where(func.col("mic").isin(*US_MICS))
            .alias("x"),
            func.col("b.symbol") == func.col("x.id_value"),
            "left",
        )
        .select(
            func.col("x.security_id"),
            func.col("b.symbol").alias("vendor_key"),
            func.bround(func.col("b.close").cast("decimal(38,18)"), 2)
            .cast("decimal(38,10)")
            .alias("close_price"),
            func.lit("USD").alias("currency"),
            "b._source",
            "b._received_at",
            "b._ingest_id",
        )
    )
    # India: NSE's text is exact ("366.85"); rows for securities outside our universe are not ours.
    india = (
        _bronze(spark, "vendor_prices_in", "nse.bhavcopy", business_date)
        .alias("b")
        .join(
            _xref_on(spark, "ISIN", business_date).alias("x"),
            func.col("b.ISIN") == func.col("x.id_value"),
        )
        .select(
            func.col("x.security_id"),
            func.col("b.ISIN").alias("vendor_key"),
            func.col("b.ClsPric").cast("decimal(38,10)").alias("close_price"),
            func.lit("INR").alias("currency"),
            "b._source",
            "b._received_at",
            "b._ingest_id",
        )
    )
    rows = us.unionByName(india)
    bad = rows.where("security_id IS NULL OR close_price IS NULL OR close_price <= 0")
    rejected = [f"{r._source}:{r.vendor_key}" for r in bad.collect()]
    staged = rows.subtract(bad).select(
        "security_id",
        func.lit(business_date).alias("price_date"),
        "close_price",
        "currency",
        func.col("_source").alias("source"),
        func.col("_received_at").alias("known_from"),
        "_ingest_id",
    )
    return _finish(
        spark,
        "tessera.market.prices_eod",
        staged,
        ["security_id", "price_date", "source"],
        ["close_price", "currency"],
        business_date,
        "market.prices_eod.validity.close_resolved_parseable_positive",
        rejected,
    )


def conform_fx_rates(spark: SparkSession, business_date: date) -> ConformResult:
    """FRED FX -> market.fx_rates, exactly as quoted (base, quote, rate); "." = no observation."""
    rows = _bronze(spark, "vendor_rates", "fred.usdinr", business_date).where(
        "value <> '.'"
    )  # holiday
    pairs = spark.createDataFrame(
        [(k, b, q) for k, (b, q) in FX_SERIES.items()],
        "series_id string, base_ccy string, quote_ccy string",
    )
    typed = rows.join(pairs, "series_id").select(
        "base_ccy",
        "quote_ccy",
        func.col("date").cast("date").alias("rate_date"),
        func.col("value").cast("decimal(38,10)").alias("rate"),
        func.lit("SIMULATED_4PM").alias("fixing"),
        func.col("_source").alias("source"),
        func.col("_received_at").alias("known_from"),
        "_ingest_id",
    )
    bad = typed.where("rate IS NULL OR rate <= 0")
    rejected = [f"{r.base_ccy}{r.quote_ccy}:{r.rate_date}" for r in bad.collect()]
    return _finish(
        spark,
        "tessera.market.fx_rates",
        typed.subtract(bad),
        ["base_ccy", "quote_ccy", "rate_date", "source"],
        ["rate", "fixing"],
        business_date,
        "market.fx_rates.validity.rate_positive",
        rejected,
    )


def conform_interest_rates(spark: SparkSession, business_date: date) -> ConformResult:
    """FRED SOFR (percent) -> market.interest_rates as a FRACTION, checked to lie in [0, 1]."""
    rows = _bronze(spark, "vendor_rates", "fred.sofr", business_date).where("value <> '.'")
    typed = rows.select(
        func.col("series_id").alias("rate_name"),
        func.col("date").cast("date").alias("rate_date"),
        (func.col("value").cast("decimal(38,10)") / func.lit(100))
        .cast("decimal(38,10)")
        .alias("rate"),
        func.col("_source").alias("source"),
        func.col("_received_at").alias("known_from"),
        "_ingest_id",
    )
    bad = typed.where("rate IS NULL OR rate < 0 OR rate > 1")  # 5.30 stored as 5.30 would fail here
    rejected = [f"{r.rate_name}:{r.rate_date}" for r in bad.collect()]
    return _finish(
        spark,
        "tessera.market.interest_rates",
        typed.subtract(bad),
        ["rate_name", "rate_date", "source"],
        ["rate"],
        business_date,
        "market.interest_rates.validity.fraction_between_0_and_1",
        rejected,
    )


def _exact_ratio(text: str) -> tuple[Decimal, Decimal]:
    """A vendor split factor as an exact fraction: "2.0" -> 2/1, "0.1" -> 1/10, "1.5" -> 3/2."""
    ratio = Fraction(Decimal(text))  # Decimal from the text, so 0.1 is exactly one tenth
    return Decimal(ratio.numerator), Decimal(ratio.denominator)


def conform_corporate_actions(spark: SparkSession, business_date: date) -> ConformResult:
    """Splits and dividends -> market.corporate_actions, one row per event (ca_id)."""
    rows = (
        _bronze(spark, "vendor_corp_actions", "yfinance.actions", business_date)
        .alias("b")
        .join(
            _xref_on(spark, "TICKER", business_date)
            .where(func.col("mic").isin(*US_MICS))
            .alias("x"),
            func.col("b.symbol") == func.col("x.id_value"),
            "left",
        )
        .select("x.security_id", "b.*")
        .collect()  # a handful of events a day: exact fractions are simplest in Python
    )
    staged, rejected = [], []
    for r in rows:
        try:
            value = Decimal(r.value)
            if r.security_id is None or value <= 0 or r.action_type not in ("SPLIT", "DIVIDEND"):
                raise ValueError("unresolved, non-positive or unknown action")
        except (InvalidOperation, ValueError):
            rejected.append(f"{r.symbol}:{r.action_type}:{r.ex_date}")
            continue
        num, den = _exact_ratio(r.value) if r.action_type == "SPLIT" else (None, None)
        cash = value if r.action_type == "DIVIDEND" else None
        ca_id = hashlib.sha256(f"{r.security_id}|{r.action_type}|{r.ex_date}".encode()).hexdigest()
        staged.append(
            (
                ca_id,
                r.security_id,
                r.action_type,
                date.fromisoformat(r.ex_date),
                None,
                None,
                num,
                den,
                cash,
                "USD" if cash is not None else None,
                r._source,
                r._received_at,
                r._ingest_id,
            )
        )
    schema = (
        "ca_id string, security_id string, action_type string, ex_date date, record_date date, "
        "pay_date date, ratio_num decimal(38,10), ratio_den decimal(38,10), "
        "cash_amount decimal(38,10), "
        "currency string, source string, known_from timestamp, _ingest_id string"
    )
    return _finish(
        spark,
        "tessera.market.corporate_actions",
        spark.createDataFrame(staged, schema),
        ["ca_id"],
        ["ratio_num", "ratio_den", "cash_amount"],
        business_date,
        "market.corporate_actions.validity.resolved_positive",
        rejected,
    )

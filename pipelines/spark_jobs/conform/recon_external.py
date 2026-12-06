"""Custodian statements -> recon.pb_positions and recon.pb_cash (P05 step 10; deep dive §7).

    make recon-external D=2026-03-16

Normalisation before anything is compared (Domain Doc 14.3, step 1):
  * account  -> (counterparty, book) through config/recon/counterparty_accounts.yaml;
  * ISIN     -> security_id through reference.security_xref valid on the date (half-open). An
               unknown identifier keeps its row with security_id null: an UNMAPPED break later,
               never a silently dropped holding;
  * numbers  -> exact Decimal from the implied-decimal text (no float anywhere);
  * lots     -> summed per (account, identifier), so a later join cannot fan out many-to-many.
Only statements whose manifest status is VALIDATED are read: a QUARANTINED or REJECTED file
never reaches silver. Writes are bitemporal (known_from = bronze _received_at), so a re-run
inserts nothing and a corrected resend closes the old version.

The PB-ALPHA CSV path is hand-built by the owner (decision #30): recon_pb_alpha.py.
"""

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import SparkSession
from pyspark.sql import functions as func
from pyspark.sql.types import (
    DateType,
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from spark_jobs.common.bitemporal import MergeCounts, bitemporal_merge
from spark_jobs.ingest.load_custodian_bronze import LAYOUT, SOURCE, TABLE
from tessera_core.fixed_width import implied_decimal

REPO = Path(__file__).resolve().parents[3]
ACCOUNTS: dict[str, dict[str, str]] = yaml.safe_load(
    (REPO / "config" / "recon" / "counterparty_accounts.yaml").read_text(encoding="utf-8")
)["accounts"]
POSITIONS, CASH = "tessera.recon.pb_positions", "tessera.recon.pb_cash"
XREF = "tessera.reference.security_xref"


@dataclass(frozen=True)
class ExtPosition:
    counterparty_id: str
    account_id: str
    book_id: str | None
    security_id: str | None
    ext_id_type: str
    ext_id_value: str
    quantity: Decimal
    price: Decimal | None  # None when the lots of one security disagree on price
    market_value: Decimal | None
    currency: str


@dataclass(frozen=True)
class ExtCash:
    counterparty_id: str
    account_id: str
    book_id: str | None
    record_type: str
    currency: str
    amount: Decimal
    value_date: date
    movement_type: str
    reference: str


def _number(fields: dict[str, str], record: str, name: str) -> Decimal:
    spec = next(f for f in LAYOUT.records[record].fields if f.name == name)
    return implied_decimal(fields[name], spec.implied_decimals, spec.signed)


def _counterparty(account: str, accounts: dict[str, dict[str, str]]) -> tuple[str, str | None]:
    mapped = accounts.get(account)
    return (
        ("CUST-BHARAT", None) if mapped is None else (mapped["counterparty_id"], mapped["book_id"])
    )


def custodian_positions(
    holdings: list[dict[str, str]],
    accounts: dict[str, dict[str, str]],
    isin_to_security: dict[str, str],
) -> list[ExtPosition]:
    """D-record fields -> one signed position per (account, ISIN), lots summed."""
    lots: dict[tuple[str, str], list[dict[str, str]]] = {}
    for h in holdings:
        lots.setdefault((h["account"], h["isin"]), []).append(h)
    out = []
    for (account, isin), group in sorted(lots.items()):
        quantity = sum((_number(h, "D", "quantity") for h in group), Decimal(0))
        prices = {_number(h, "D", "price") for h in group}
        price = prices.pop() if len(prices) == 1 else None
        counterparty, book = _counterparty(account, accounts)
        out.append(
            ExtPosition(
                counterparty,
                account,
                book,
                isin_to_security.get(isin),
                "ISIN",
                isin,
                quantity,
                price,
                None if price is None else quantity * price,
                group[0]["currency"],
            )
        )
    return out


def custodian_cash(
    balances: list[dict[str, str]], accounts: dict[str, dict[str, str]]
) -> list[ExtCash]:
    """C-record fields -> closing balances (record_type BAL, movement_type CLOSING)."""
    out = []
    for c in balances:
        counterparty, book = _counterparty(c["account"], accounts)
        out.append(
            ExtCash(
                counterparty,
                c["account"],
                book,
                "BAL",
                c["currency"],
                _number(c, "C", "closing_balance"),
                datetime.strptime(c["value_date"], "%Y%m%d").date(),  # noqa: DTZ007 (a date)
                "CLOSING",
                "",
            )
        )
    return out


def isin_map(spark: SparkSession, business_date: date) -> dict[str, str]:
    """ISIN -> security_id valid on the date (valid_from <= d < valid_to; null = still valid)."""
    d = func.lit(business_date)
    rows = (
        spark.table(XREF)
        .where((func.col("id_type") == "ISIN") & (func.col("valid_from") <= d))
        .where(func.col("valid_to").isNull() | (d < func.col("valid_to")))
        .select("id_value", "security_id")
        .distinct()
        .collect()
    )
    return {r.id_value: r.security_id for r in rows}


@dataclass(frozen=True)
class ConformCounts:
    positions: MergeCounts
    cash: MergeCounts


_META = [
    StructField("source_file_id", StringType(), False),
    StructField("valid_from", DateType(), False),
    StructField("valid_to", DateType()),
    StructField("known_from", TimestampType(), False),
]
_DEC = DecimalType(38, 10)
POSITION_SCHEMA = StructType(
    [
        StructField("business_date", DateType(), False),
        StructField("counterparty_id", StringType(), False),
        StructField("account_id", StringType(), False),
        StructField("book_id", StringType()),
        StructField("security_id", StringType()),
        StructField("ext_id_type", StringType(), False),
        StructField("ext_id_value", StringType(), False),
        StructField("quantity", _DEC, False),
        StructField("price", _DEC),
        StructField("market_value", _DEC),
        StructField("currency", StringType(), False),
        *_META,
    ]
)
CASH_SCHEMA = StructType(
    [
        StructField("business_date", DateType(), False),
        StructField("counterparty_id", StringType(), False),
        StructField("account_id", StringType(), False),
        StructField("book_id", StringType()),
        StructField("record_type", StringType(), False),
        StructField("currency", StringType(), False),
        StructField("amount", _DEC, False),
        StructField("value_date", DateType(), False),
        StructField("movement_type", StringType(), False),
        StructField("reference", StringType(), False),
        *_META,
    ]
)
POSITION_KEYS = ["business_date", "counterparty_id", "account_id", "ext_id_type", "ext_id_value"]
POSITION_VALUES = ["book_id", "security_id", "quantity", "price", "market_value", "currency"]
CASH_KEYS = [
    "business_date",
    "counterparty_id",
    "account_id",
    "record_type",
    "currency",
    "movement_type",
    "reference",
]
CASH_VALUES = ["book_id", "amount", "value_date"]


def conform_custodian(spark: SparkSession, business_date: date) -> ConformCounts:
    validated = (
        spark.table("tessera.meta.ingestion_manifest")
        .where((func.col("source") == SOURCE) & (func.col("business_date") == business_date))
        .where(func.col("status") == "VALIDATED")
        .select(func.col("ingest_id").alias("_ingest_id"))
    )
    lines = (
        spark.table(TABLE)
        .join(validated, "_ingest_id")
        .where(func.col("record_type").isin("D", "C"))
        .collect()
    )
    xref = isin_map(spark, business_date)
    positions: list[tuple[Any, ...]] = []
    cash: list[tuple[Any, ...]] = []
    for file_id in sorted({r._ingest_id for r in lines}):  # one statement per file; lots within it
        mine = [r for r in lines if r._ingest_id == file_id]
        meta = (file_id, business_date, None, mine[0]._received_at)
        for p in custodian_positions(
            [dict(r.fields) for r in mine if r.record_type == "D"], ACCOUNTS, xref
        ):
            positions.append(
                (
                    business_date,
                    p.counterparty_id,
                    p.account_id,
                    p.book_id,
                    p.security_id,
                    p.ext_id_type,
                    p.ext_id_value,
                    p.quantity,
                    p.price,
                    p.market_value,
                    p.currency,
                    *meta,
                )
            )
        for c in custodian_cash([dict(r.fields) for r in mine if r.record_type == "C"], ACCOUNTS):
            cash.append(
                (
                    business_date,
                    c.counterparty_id,
                    c.account_id,
                    c.book_id,
                    c.record_type,
                    c.currency,
                    c.amount,
                    c.value_date,
                    c.movement_type,
                    c.reference,
                    *meta,
                )
            )
    return ConformCounts(
        bitemporal_merge(
            spark,
            POSITIONS,
            spark.createDataFrame(positions, POSITION_SCHEMA),
            POSITION_KEYS,
            POSITION_VALUES,
        ),
        bitemporal_merge(
            spark, CASH, spark.createDataFrame(cash, CASH_SCHEMA), CASH_KEYS, CASH_VALUES
        ),
    )


def main() -> None:
    import argparse

    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description="Custodian statements -> recon silver")
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    spark = build_session(Settings(), "recon_external")
    spark.sparkContext.setLogLevel("WARN")
    counts = conform_custodian(spark, args.date)
    print(f"{args.date}: positions {counts.positions}, cash {counts.cash}")


if __name__ == "__main__":
    main()

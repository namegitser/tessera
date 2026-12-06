"""P05 step 16 through Spark: the golden day's breaks, re-run idempotency, auto-clear on D+1,
and a person's move surviving an engine re-run. Inputs are the doc's worked example 2."""

from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

from pyspark.sql import SparkSession

from spark_jobs.engines.recon.run_recon import BREAKS, HISTORY, run_recon
from spark_jobs.marts.fact_break import build_fact_break

D1, D2 = date(2026, 3, 16), date(2026, 3, 17)
ACC, BOOK = "PBA-TSR-USLS", "TSR-USLS"
Dec = Decimal


def put(spark: SparkSession, table: str, rows: list[dict[str, Any]]) -> None:
    """Rows as dicts; nullable columns not given are null, required ones get a typed placeholder
    (bitemporal tables also get a current version known since D1 10:00 UTC)."""
    schema = spark.table(table).schema
    names = {f.name for f in schema.fields}
    filler = {
        "string": "x",
        "date": D1,
        "boolean": False,
        "int": 0,
        "bigint": 0,
        "timestamp": datetime(2026, 3, 16, 10, tzinfo=UTC),
    }
    full = []
    for r in rows:
        if "known_from" in names:
            r = {"known_from": datetime(2026, 3, 16, 10, tzinfo=UTC), "is_current": True} | r
        values = []
        for f in schema.fields:
            v = r.get(f.name)
            if v is None and not f.nullable:
                kind = f.dataType.simpleString()
                v = Dec(0) if kind.startswith("decimal") else filler[kind]
            values.append(v)
        full.append(tuple(values))
    spark.createDataFrame(full, schema).writeTo(table).append()


def seed(spark: SparkSession) -> None:
    for d in (D1, D2):
        put(
            spark,
            "tessera.accounting.positions_eod",
            [
                {
                    "business_date": d,
                    "book_id": BOOK,
                    "security_id": "A",
                    "currency": "USD",
                    "quantity": Dec(1200),
                    "price": Dec("115.00"),
                },
                {
                    "business_date": d,
                    "book_id": BOOK,
                    "security_id": "B",
                    "currency": "USD",
                    "quantity": Dec(-1000),
                    "price": Dec("23.50"),
                },
            ],
        )
        put(
            spark,
            "tessera.accounting.cash_balances",
            [
                {
                    "business_date": d,
                    "book_id": BOOK,
                    "currency": "USD",
                    "balance": Dec("1000000.00"),
                }
            ],
        )
    put(
        spark,
        "tessera.accounting.ca_entitlements",
        [  # booked once, on the ex-date
            {
                "business_date": D1,
                "ca_id": "CA-A-DIV",
                "book_id": BOOK,
                "security_id": "A",
                "currency": "USD",
                "kind": "DIVIDEND_RECEIVABLE",
                "amount": Dec("500.00"),
                "realised": Dec(0),
            }
        ],
    )
    put(
        spark,
        "tessera.trading.trades",
        [
            {
                "trade_id": "T-20260316-0001",
                "version": 1,
                "status": "ACTIVE",
                "book_id": BOOK,
                "security_id": "A",
                "side": "BUY",
                "quantity": Dec(200),
                "signed_quantity": Dec(200),
                "price": Dec("112.00"),
                "commission": Dec("20.00"),
                "trade_currency": "USD",
                "trade_date": D1,
                "settle_date": D2,
                "valid_from": D1,
            }
        ],
    )
    put(
        spark,
        "tessera.market.corporate_actions",
        [
            {
                "ca_id": "CA-B-SPLIT",
                "security_id": "B",
                "action_type": "SPLIT",
                "ex_date": D1,
                "ratio_num": Dec(2),
                "ratio_den": Dec(1),
            },
            {
                "ca_id": "CA-A-DIV",
                "security_id": "A",
                "action_type": "DIVIDEND",
                "ex_date": D1,
                "pay_date": date(2026, 3, 20),
                "cash_amount": Dec("0.50"),
            },
        ],
    )
    put(
        spark,
        "tessera.recon.pb_transactions",
        [
            {
                "business_date": D1,
                "counterparty_id": "PB-ALPHA",
                "account_id": ACC,
                "book_id": BOOK,
                "broker_ref": "PBA-889201",
                "client_ref": "T-20260316-0001",
                "trade_date": D1,
                "settle_date": D2,
                "security_id": "A",
                "ext_id_type": "CUSIP",
                "ext_id_value": "STOCKA001",
                "side": "BUY",
                "quantity": Dec(200),
                "price": Dec("112.00"),
                "commission": Dec("20.00"),
                "net_amount": Dec("22420.00"),
                "currency": "USD",
                "source_file_id": "f",
                "valid_from": D1,
            }
        ],
    )


def broker_day(spark: SparkSession, d: date, qty_a: str, qty_b: str) -> None:
    def pos(sec: str, qty: str, price: str) -> dict[str, Any]:
        return {
            "business_date": d,
            "counterparty_id": "PB-ALPHA",
            "account_id": ACC,
            "book_id": BOOK,
            "security_id": sec,
            "ext_id_type": "CUSIP",
            "ext_id_value": f"STOCK{sec}001",
            "quantity": Dec(qty),
            "price": Dec(price),
            "market_value": Dec(qty) * Dec(price),
            "currency": "USD",
            "source_file_id": "f",
            "valid_from": d,
            "known_from": datetime.combine(d, datetime.min.time(), UTC).replace(hour=22),
        }

    put(spark, "tessera.recon.pb_positions", [pos("A", qty_a, "115.00"), pos("B", qty_b, "23.50")])
    put(
        spark,
        "tessera.recon.pb_cash",
        [
            {
                "business_date": d,
                "counterparty_id": "PB-ALPHA",
                "account_id": ACC,
                "book_id": BOOK,
                "record_type": "BAL",
                "currency": "USD",
                "amount": Dec("1000000.00"),
                "value_date": d,
                "movement_type": "CLOSING",
                "reference": "",
                "source_file_id": "f",
                "valid_from": d,
                "known_from": datetime.combine(d, datetime.min.time(), UTC).replace(hour=22),
            }
        ],
    )


def test_golden_recon_through_spark(spark: SparkSession, tables: list[str]) -> None:
    seed(spark)
    broker_day(spark, D1, "1000", "-500")
    first = run_recon(spark, D1, "run-1")
    snapshot = spark.table(BREAKS).where(f"business_date = '{D1}'").orderBy("natural_key").collect()
    assert [(r.recon_type, r.break_type, r.rule_cause_hint, r.diff_base) for r in snapshot] == [
        ("CASH_MOVEMENT", "INTERNAL_ONLY", "TIMING", Dec("500.00")),  # B3
        ("POSITION", "QUANTITY", "TIMING", Dec("23000.00")),  # B1
        ("POSITION", "QUANTITY", "MISSED_CORP_ACTION", Dec("-11750.00")),  # B2
    ]
    assert (first.breaks, first.new, first.events_inserted) == (3, 3, 3)
    before = {r.break_id for r in snapshot}

    again = run_recon(spark, D1, "run-2")  # idempotent: same ids, no new events
    assert again.events_inserted == 0
    assert {
        r.break_id for r in spark.table(BREAKS).where(f"business_date = '{D1}'").collect()
    } == before

    broker_day(spark, D2, "1200", "-1000")  # the broker settles A and applies the split
    day2 = run_recon(spark, D2, "run-3")
    rows = {
        r.natural_key.split("|")[-1]: r
        for r in spark.table(BREAKS).where(f"business_date = '{D2}'").collect()
    }
    assert (day2.cleared, rows["A"].status, rows["B"].status) == (2, "AUTO_CLEARED", "AUTO_CLEARED")
    b3 = next(r for r in rows.values() if r.recon_type == "CASH_MOVEMENT")
    assert (b3.status, b3.age_bd, b3.break_id in before) == ("OPEN", 1, True)

    # A person picks B3 up; an engine re-run of D2 keeps their status.
    spark.sql(
        f"INSERT INTO {HISTORY} VALUES ('{b3.break_id}', DATE'{D2}', "
        "TIMESTAMP'2026-03-17 09:00:00', 'OPEN', 'INVESTIGATING', 'user:kavita', 'MANUAL', "
        "NULL, NULL)"
    )
    run_recon(spark, D2, "run-4")
    [b3_again] = (
        spark.table(BREAKS)
        .where(f"business_date = '{D2}' AND break_id = '{b3.break_id}'")
        .collect()
    )
    assert b3_again.status == "INVESTIGATING"
    assert (
        spark.table(HISTORY).where("actor = 'engine' AND to_status = 'AUTO_CLEARED'").count() == 2
    )

    # Step 17: the gold fact. Bucket "1" holds B3 (open) and B1/B2 (cleared today, age 1).
    for _ in range(2):  # idempotent
        assert build_fact_break(spark, D2) == 3
    fact = spark.table("tessera.ops_mart.fact_break").where(f"business_date = '{D2}'")
    open_rows = fact.where("NOT is_cleared_today").collect()
    assert [(r.age_bucket, r.status, r.cause, r.is_new_today) for r in open_rows] == [
        ("1", "INVESTIGATING", "TIMING", False)
    ]
    assert fact.where("is_cleared_today AND age_bucket = '1'").count() == 2


def test_a_counterparty_without_a_delivery_is_not_reconciled(
    spark: SparkSession, tables: list[str]
) -> None:
    seed(spark)  # fund positions exist, but PB-ALPHA delivered nothing for D1
    assert run_recon(spark, D1, "run-1").breaks == 0

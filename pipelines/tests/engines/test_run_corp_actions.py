"""Spec for the corporate actions step on Spark (P03 steps 7 and 9): ledger, entitlements, the
unapplied report, and re-runs that change nothing."""

from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

from pyspark.sql import SparkSession

from spark_jobs.engines.core.corp_actions import Action
from spark_jobs.engines.run_corp_actions import apply_actions, run_corp_actions

D = Decimal
DAY0, DAY1 = date(2026, 3, 13), date(2026, 3, 16)
K = datetime(2026, 3, 17, 1, 30, tzinfo=UTC)
LOTS = "tessera.accounting.tax_lots"


def _lot(lot_id: str, security: str, qty: str, unit: str, ccy: str = "USD") -> dict[str, Any]:
    q, u = D(qty), D(unit)
    return {
        "business_date": DAY0, "lot_id": lot_id, "book_id": "TSR-USLS", "security_id": security,
        "currency": ccy, "open_date": date(2026, 1, 5), "quantity": q, "unit_cost_local": u,
        "cost_local": q * u, "fx_at_open": D(1), "cost_base": q * u,
    }  # fmt: skip


def _insert(spark: SparkSession, table: str, rows: list[dict[str, Any]]) -> None:
    schema = spark.table(table).schema
    data = [tuple(r.get(f.name) for f in schema.fields) for r in rows]
    spark.createDataFrame(data, schema).writeTo(table).append()


def _action(ca_id: str, security: str, kind: str, **kw: Any) -> dict[str, Any]:
    return {"ca_id": ca_id, "security_id": security, "action_type": kind, "ex_date": DAY1,
            "source": "yfinance.actions", "known_from": datetime(2026, 3, 16, tzinfo=UTC),
            "is_current": True, "_ingest_id": ca_id} | kw  # fmt: skip


def _day(spark: SparkSession) -> None:
    """Part 22 Day 1: A long 1,000 goes ex-dividend 0.50; B short 500 splits 2-for-1; plus C,
    held, with a split whose ratio the vendor did not send."""
    _insert(spark, LOTS, [_lot("A0", "A", "1000", "100"), _lot("B0", "B", "-500", "50"),
                          _lot("C0", "C", "10", "5")])  # fmt: skip
    _insert(spark, "tessera.market.corporate_actions", [
        _action("CA-A", "A", "DIVIDEND", cash_amount=D("0.50"), currency="USD"),
        _action("CA-B", "B", "SPLIT", ratio_num=D(2), ratio_den=D(1)),
        _action("CA-C", "C", "SPLIT"),
        _action("CA-Z", "Z", "DIVIDEND", cash_amount=D(1)),  # nobody holds Z: no ledger row
    ])  # fmt: skip


def _table(spark: SparkSession, table: str) -> list[tuple[Any, ...]]:
    return sorted(tuple(r) for r in spark.table(table).collect())


def test_ledger_entitlements_and_unapplied(spark: SparkSession, tables: list[str]) -> None:
    _day(spark)

    run_corp_actions(spark, DAY1, K)

    ledger = {(r.ca_id, r.status, r.reason) for r in spark.table(
        "tessera.accounting.corp_action_applications").collect()}  # fmt: skip
    assert ledger == {
        ("CA-A", "APPLIED", None),
        ("CA-B", "APPLIED", None),
        ("CA-C", "UNAPPLIED", "missing split ratio"),
    }
    (ent,) = spark.table("tessera.accounting.ca_entitlements").collect()
    assert (ent.ca_id, ent.kind, ent.amount) == ("CA-A", "DIVIDEND_RECEIVABLE", D("500"))
    (gap,) = spark.table("tessera.ops_mart.fact_unapplied_corp_actions").collect()
    assert (gap.ca_id, gap.security_id, gap.reason) == ("CA-C", "C", "missing split ratio")


def test_ca_rerun_leaves_every_table_identical(spark: SparkSession, tables: list[str]) -> None:
    _day(spark)
    run_corp_actions(spark, DAY1, K)
    names = ("tessera.accounting.corp_action_applications", "tessera.accounting.ca_entitlements",
             "tessera.ops_mart.fact_unapplied_corp_actions")  # fmt: skip
    before = [_table(spark, t) for t in names]

    run_corp_actions(spark, DAY1, K)

    assert [_table(spark, t) for t in names] == before


def test_adjusted_lots_keep_their_other_columns() -> None:
    opening = [_lot("B0", "B", "-500", "50"), _lot("A0", "A", "1000", "100")]
    split = {"B": [Action("CA-B", "SPLIT", ratio_num=D(2), ratio_den=D(1))]}

    lots, outcomes = apply_actions(opening, split, {"TSR-USLS": "FIFO"})

    by_id = {lot["lot_id"]: lot for lot in lots}
    assert (by_id["B0"]["quantity"], by_id["B0"]["unit_cost_local"]) == (D(-1000), D(25))
    assert by_id["B0"]["fx_at_open"] == D(1) and by_id["A0"] == opening[1]  # A untouched
    assert [o.security_id for o in outcomes] == ["B"]

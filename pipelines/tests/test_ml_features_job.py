"""ml_features build job (P08 steps 4, 7; acceptance tests: no future knowledge, idempotency).

The leakage test is the doc's: build features for D, append rows Tessera learned after k(D),
rebuild, and the partition must not change.
"""

from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import pytest
from pyspark.sql import SparkSession

from engine_fixtures import insert
from spark_jobs.ml_features.build_features import OUT_BREAKS, run

DAY = date(2026, 3, 16)  # Monday
K = datetime(2026, 3, 17, 1, 30, tzinfo=UTC)  # k(DAY), ADR 0013
EARLY = datetime(2026, 3, 16, 12, 0, tzinfo=UTC)
LATE = datetime(2026, 3, 17, 6, 0, tzinfo=UTC)  # after k: must stay invisible
SILVER = {"is_current": True, "_ingest_id": "x"}
D = Decimal


def _break(bid: str, d: date, sec: str, **kw: Any) -> dict[str, Any]:
    row = {
        "business_date": d,
        "break_id": bid,
        "natural_key": f"POSITION|PB-ALPHA|ACC1|{sec}",
        "recon_type": "POSITION",
        "break_type": "QUANTITY",
        "counterparty_id": "PB-ALPHA",
        "account_id": "ACC1",
        "book_id": "TSR-USLS",
        "security_id": sec,
        "currency": "USD",
        "internal_qty": D(2000),
        "external_qty": D(1000),
        "internal_price": D(50),
        "external_price": D(50),
        "diff_local": D(50000),
        "qty_effect_local": D(50000),
        "fx_rate": D(1),
        "diff_base": D(50000),
        "abs_diff_base": D(50000),
        "status": "OPEN",
        "first_seen_date": d,
        "age_bd": 0,
        "run_id": "r",
        "engine_version": "recon-1.0",
        "tolerance_config_version": "t",
    }
    return row | kw


def _trade(tid: str, trade_date: date, known_from: datetime) -> dict[str, Any]:
    return SILVER | {
        "trade_id": tid,
        "version": 1,
        "event_id": tid,
        "event_type": "NEW",
        "status": "NEW",
        "fund_id": "TSR-MASTER",
        "book_id": "TSR-USLS",
        "security_id": "SEC-B",
        "side": "BUY",
        "quantity": D(10),
        "signed_quantity": D(10),
        "price": D(50),
        "commission": D(0),
        "fees": D(0),
        "trade_currency": "USD",
        "settle_currency": "USD",
        "trade_date": trade_date,
        "settle_date": trade_date,
        "counterparty_id": "PB-ALPHA",
        "event_time": known_from,
        "valid_from": trade_date,
        "known_from": known_from,
    }


def _ca(ca_id: str, ex: date, known_from: datetime) -> dict[str, Any]:
    return SILVER | {
        "ca_id": ca_id,
        "security_id": "SEC-B",
        "action_type": "SPLIT",
        "ex_date": ex,
        "ratio_num": D(2),
        "ratio_den": D(1),
        "source": "s",
        "known_from": known_from,
    }


@pytest.fixture
def day(spark: SparkSession, tables: list[str]) -> SparkSession:
    insert(
        spark,
        "tessera.recon.breaks",
        [
            _break("b-fri", date(2026, 3, 13), "SEC-B"),  # Friday: the previous business day
            _break("b-mon", DAY, "SEC-B", rule_cause_hint="MISSED_CORP_ACTION"),
        ],
    )
    insert(
        spark,
        "tessera.recon.break_history",
        [
            {
                "break_id": "b-fri",
                "business_date": date(2026, 3, 13),
                "event_ts": EARLY,
                "to_status": "OPEN",
                "actor": "recon",
            },
        ],
    )
    insert(spark, "tessera.trading.trades", [_trade("t1", date(2026, 3, 12), EARLY)])
    insert(spark, "tessera.market.corporate_actions", [_ca("ca1", DAY, EARLY)])
    insert(
        spark,
        "tessera.reference.securities",
        [
            {
                "security_id": "SEC-B",
                "currency": "USD",
                "asset_class": "EQUITY",
                "sector": "Tech",
                "country": "US",
                "attr_hash": "h",
                "valid_from": date(2020, 1, 1),
                "is_current": True,
            },
        ],
    )
    return spark


def _partition(spark: SparkSession) -> list[tuple[Any, ...]]:
    rows = spark.table(OUT_BREAKS).where(f"as_of_date = DATE '{DAY}'").drop("_computed_at")
    return sorted(tuple(r) for r in rows.collect())


def test_break_features_for_the_missed_split(day: SparkSession) -> None:
    counts = run(day, DAY)
    assert counts["break_features"] == 1
    (r,) = day.table(OUT_BREAKS).where(f"as_of_date = DATE '{DAY}'").collect()
    assert (r.break_id, r.security_type, r.break_kind) == ("b-mon", "EQUITY", "QUANTITY")
    assert r.qty_ratio == pytest.approx(2.0)
    assert r.frac_mv_from_qty == pytest.approx(1.0)
    assert r.ca_within_3d is True
    assert r.days_since_trade == 2  # Thu 12th -> Mon 16th
    assert r.sec_break_rate_60d == pytest.approx(1 / 60)
    assert r.existed_yesterday is True  # Friday's break was still open at Friday's cutoff
    assert r.as_of_ts.astimezone(UTC) == K


def test_rows_known_after_the_cutoff_change_nothing(day: SparkSession) -> None:
    run(day, DAY)
    before = _partition(day)
    insert(day, "tessera.trading.trades", [_trade("t2", DAY, LATE)])  # booked late
    insert(day, "tessera.market.corporate_actions", [_ca("ca2", date(2026, 3, 18), LATE)])
    insert(
        day,
        "tessera.recon.break_history",
        [
            {
                "break_id": "b-fri",
                "business_date": date(2026, 3, 13),
                "event_ts": LATE,
                "to_status": "RESOLVED",
                "actor": "priya",
            },
        ],
    )
    run(day, DAY)
    assert _partition(day) == before


def test_rerun_is_idempotent(day: SparkSession) -> None:
    run(day, DAY)
    first = _partition(day)
    run(day, DAY)
    assert _partition(day) == first
    assert day.table(OUT_BREAKS).count() == 1  # the partition was replaced, not appended


def test_label_job_writes_fault_and_timing_labels(day: SparkSession) -> None:
    from spark_jobs.ml_features.build_labels import OUT_BREAKS as LABELS
    from spark_jobs.ml_features.build_labels import Fault
    from spark_jobs.ml_features.build_labels import run as run_labels

    insert(
        day, "tessera.recon.breaks", [_break("b-timing", DAY, "SEC-A", rule_cause_hint="TIMING")]
    )
    counts = run_labels(day, DAY, DAY, [Fault(DAY, "PB_SPLIT_NOT_APPLIED", "ACC1|SEC-B")])
    got = {r.break_id: (r.label, r.label_source) for r in day.table(LABELS).collect()}
    assert got == {
        "b-mon": ("MISSED_CORP_ACTION", "SIM_FAULT"),
        "b-timing": ("TIMING", "TIMING_RULE"),
    }
    assert counts["break_labels"] == 2


def test_feast_materialize_ends_at_the_knowledge_cutoff(monkeypatch: pytest.MonkeyPatch) -> None:
    from spark_jobs.ml_features.feast_materialize import command

    monkeypatch.setenv("TESSERA_FEAST_BIN", "/opt/feast-venv/bin/feast")
    cmd = command(DAY)
    assert cmd[0] == "/opt/feast-venv/bin/feast" and cmd[-2:] == [
        "materialize-incremental",
        "2026-03-17T01:30:00",
    ]

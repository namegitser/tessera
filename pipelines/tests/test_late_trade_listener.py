"""Specs for the late-trade listener and restatement requests (P06 step 19; deep dive §13).

A trade is late for its trade date D when the broker received it after k(D) = D+1 07:00 IST
(ADR 0013): the NAV for D was struck without it. Each late (trade_id, version) becomes ONE
meta.restatement_requests row; only a newly inserted row triggers the restatement DAG, so a
duplicate Kafka delivery starts nothing.
"""

import os
import uuid
from datetime import UTC, date, datetime
from typing import Any

import pytest

from spark_jobs.ops.late_trade_listener import handle, is_late, request_id
from spark_jobs.ops.restatement_requests import affected_dates

D = date(2026, 3, 16)


def test_late_means_received_after_the_knowledge_cutoff() -> None:
    assert not is_late(D, datetime(2026, 3, 17, 1, 29, tzinfo=UTC))  # 06:59 IST on D+1
    assert is_late(D, datetime(2026, 3, 17, 3, 0, tzinfo=UTC))  # 08:30 IST on D+1


def test_request_id_is_deterministic_per_trade_version() -> None:
    assert request_id("T1", 2) == request_id("T1", 2) != request_id("T1", 3)


def test_affected_dates_roll_forward_from_the_earliest_trade_date() -> None:
    """Positions roll forward: every closed date from the earliest late trade date changes."""
    navs = [date(2026, 3, 13), date(2026, 3, 16), date(2026, 3, 17), date(2026, 3, 18)]
    assert affected_dates([date(2026, 3, 17), D], navs) == navs[1:]
    assert affected_dates([date(2026, 3, 20)], navs) == []


class Recorder:
    """Stands in for Postgres (insert-if-new) and the Airflow REST call."""

    def __init__(self) -> None:
        self.rows: set[tuple[str, int]] = set()
        self.triggered: list[dict[str, Any]] = []

    def record(self, trade_id: str, version: int, trade_date: date) -> str | None:
        if (trade_id, version) in self.rows:
            return None
        self.rows.add((trade_id, version))
        return request_id(trade_id, version)

    def trigger(self, from_date: date, request_ids: list[str]) -> None:
        self.triggered.append({"from_date": from_date, "request_ids": request_ids})


def test_a_duplicate_late_event_triggers_one_restatement() -> None:
    event = {"trade_id": "T9", "version": 1, "trade_date": D}
    late = datetime(2026, 3, 17, 3, 0, tzinfo=UTC)
    rec = Recorder()

    assert handle(event, late, rec.record, rec.trigger) is True
    assert handle(event, late, rec.record, rec.trigger) is False  # same event delivered again

    assert rec.triggered == [{"from_date": D, "request_ids": [request_id("T9", 1)]}]


def test_an_on_time_event_is_ignored() -> None:
    rec = Recorder()
    on_time = datetime(2026, 3, 16, 14, 0, tzinfo=UTC)
    assert handle({"trade_id": "T1", "version": 1, "trade_date": D}, on_time, rec.record,
                  rec.trigger) is False  # fmt: skip
    assert rec.rows == set() and rec.triggered == []


@pytest.mark.skipif("TESSERA_OPS_DSN" not in os.environ, reason="needs the ops database")
def test_postgres_keeps_one_request_per_trade_version() -> None:
    import psycopg

    from spark_jobs.ops.restatement_requests import record_request

    dsn = os.environ["TESSERA_OPS_DSN"]
    trade = f"spec-{uuid.uuid4()}"
    first = record_request(dsn, trade, 1, D)
    second = record_request(dsn, trade, 1, D)
    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            "SELECT status FROM meta.restatement_requests WHERE trade_id = %s", (trade,)
        ).fetchall()
        conn.execute("DELETE FROM meta.restatement_requests WHERE trade_id = %s", (trade,))
    assert first == request_id(trade, 1) and second is None
    assert rows == [("PENDING",)]

"""P10 step 22: an analyst approves a proven fix exactly once; others cannot; a rejection needs a
reason. The proposal is made by the real job and graph, paused in Postgres, resumed by the API."""

import os
import uuid
from collections.abc import Iterator
from datetime import date
from decimal import Decimal
from typing import Any

import psycopg
import pytest
from fastapi.testclient import TestClient

from ops_api.auth import issue
from ops_api.db import migrate
from ops_api.main import app

DAY = date(2031, 1, 3)  # test-only date


@pytest.fixture(scope="module")
def db() -> Iterator[str]:
    url = os.environ.get("TESSERA_OPS_DSN")
    if not url:
        pytest.skip("needs the ops database: TESSERA_OPS_DSN")
    migrate(url)
    yield url


def propose(db: str, security: str, ours: str, theirs: str, trades: list[dict[str, Any]]) -> str:
    """Run the investigation job for one break; returns its (unique) break id."""
    from langgraph.checkpoint.postgres import PostgresSaver

    from tessera_agents.break_investigation_job import run
    from tessera_agents.tools.breaks import GoldBreakFacts
    from tessera_core.queries.backend import MemoryBackend

    break_id = f"TEST-{security}-{uuid.uuid4().hex[:8]}"
    gold = MemoryBackend(
        {
            "recon.breaks": [
                {
                    "business_date": DAY,
                    "break_id": break_id,
                    "recon_type": "POSITION",
                    "break_type": "QUANTITY",
                    "status": "OPEN",
                    "counterparty_id": "PB-ALPHA",
                    "book_id": "TSR-USLS",
                    "security_id": security,
                    "internal_qty": Decimal(ours),
                    "external_qty": Decimal(theirs),
                }
            ],
            "trading.trades": trades,
        }
    )
    with psycopg.connect(db, autocommit=True) as conn, PostgresSaver.from_conn_string(db) as saver:
        saver.setup()
        assert run(conn, GoldBreakFacts(gold), DAY, saver)["proposed"] == 1
    return break_id


def as_user(sub: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {issue(sub)}"}


TIMING_TRADE = {
    "trade_id": "T-200",
    "book_id": "TSR-USLS",
    "security_id": "STOCK-A",
    "signed_quantity": Decimal(200),
    "trade_date": DAY,
    "settle_date": date(2031, 1, 6),
    "status": "ACTIVE",
    "is_current": True,
}


def test_analyst_approves_a_proven_fix_exactly_once(db: str) -> None:
    break_id = propose(db, "STOCK-A", "1200", "1000", [TIMING_TRADE])
    c, url = TestClient(app), f"/v1/breaks/{break_id}/decision"
    assert c.post(url, json={"action": "APPROVE"}, headers=as_user("arjun")).status_code == 403
    edit = {"action": "ESCALATE", "reason": "x"}
    r = c.post(url, json={"action": "APPROVE", "edited": edit}, headers=as_user("priya"))
    assert r.status_code == 422  # an edit cannot swap the action
    r = c.post(url, json={"action": "APPROVE"}, headers=as_user("priya"))
    assert r.status_code == 200 and r.json()["status"] == "EXECUTED"
    assert (
        r.json()["result"]["action"] == "MARK_TIMING" and r.json()["result"]["status"] == "QUEUED"
    )
    assert c.post(url, json={"action": "APPROVE"}, headers=as_user("priya")).status_code == 404
    with psycopg.connect(db) as conn:
        assert conn.execute(
            "SELECT count(*), max(approved_by) FROM ops.break_actions WHERE break_id = %s",
            (break_id,),
        ).fetchone() == (1, "priya")
        audit = conn.execute(
            "SELECT actor_id FROM audit.events"
            " WHERE entity_id = %s AND action = 'BREAK_FIX_APPROVED'",
            (break_id,),
        ).fetchall()
    assert audit == [("priya",)]


def test_rejection_needs_a_reason_and_executes_nothing(db: str) -> None:
    break_id = propose(db, "STOCK-Z", "10", "7", [])  # nothing provable: ESCALATE
    c, url = TestClient(app), f"/v1/breaks/{break_id}/decision"
    assert c.post(url, json={"action": "REJECT"}, headers=as_user("priya")).status_code == 422
    r = c.post(url, json={"action": "REJECT", "reason": "booked late"}, headers=as_user("priya"))
    assert r.status_code == 200 and r.json()["status"] == "REJECTED"
    with psycopg.connect(db) as conn:
        assert conn.execute(
            "SELECT count(*) FROM ops.break_actions WHERE break_id = %s", (break_id,)
        ).fetchone() == (0,)
        assert conn.execute(
            "SELECT status, decided_by, reason FROM ops.break_proposals WHERE break_id = %s",
            (break_id,),
        ).fetchone() == ("REJECTED", "priya", "booked late")

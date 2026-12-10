"""Ops console API (P10 steps 13, 14, 16): append-only audit with a hash chain, maker-checker
twice (API and database), and review decisions that resume the paused extraction thread."""

import json
import os
from collections.abc import Iterator
from datetime import date
from decimal import Decimal
from typing import Any

import psycopg
import pytest
from fastapi.testclient import TestClient

from loan_notices import render
from loan_notices.ground_truth import Loan, Notice, rate_reset
from ops_api import audit
from ops_api.db import migrate
from ops_api.main import app, loans
from tessera_core.credit.validation import LoanContext

pytestmark = pytest.mark.skipif(
    "TESSERA_OPS_DSN" not in os.environ, reason="needs the ops database"
)
D = Decimal
LOANS = {"L2": LoanContext("L2", "USD", D("2000000.00"))}


@pytest.fixture(scope="module")
def db() -> Iterator[str]:
    url = os.environ["TESSERA_OPS_DSN"]
    migrate(url)
    yield url


def token(client: TestClient, sub: str) -> dict[str, str]:
    return {
        "Authorization": "Bearer "
        + client.post("/v1/dev/token", params={"sub": sub}).json()["access_token"]
    }


def test_audit_is_append_only_and_chained(db: str) -> None:
    with psycopg.connect(db, autocommit=True) as conn:
        audit.write(
            conn, "priya", "TEST", "test", "t1", before={"a": 1}, after={"a": 2}, reason="spec"
        )
        for sql in ("UPDATE audit.events SET reason = 'x'", "DELETE FROM audit.events"):
            with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
                conn.execute(sql)
        assert audit.verify_chain(conn)


def test_maker_cannot_approve_own_override(db: str) -> None:
    client = TestClient(app)
    body = {
        "security_id": "S1",
        "business_date": "2026-03-16",
        "price": "101.25",
        "currency": "USD",
        "reason": "stale vendor price",
    }
    oid = client.post("/v1/prices/overrides", json=body, headers=token(client, "arjun")).json()[
        "override_id"
    ]
    assert (
        client.post(
            f"/v1/prices/overrides/{oid}/approve", headers=token(client, "arjun")
        ).status_code
        == 409
    )
    ok = client.post(f"/v1/prices/overrides/{oid}/approve", headers=token(client, "finance_lead"))
    assert ok.status_code == 200 and ok.json()["status"] == "APPROVED"
    with psycopg.connect(db, autocommit=True) as conn, pytest.raises(psycopg.errors.CheckViolation):
        conn.execute(
            "INSERT INTO ops.price_overrides (security_id, business_date, price, currency, reason,"
            " maker_id, checker_id) VALUES ('S2', '2026-03-16', 1, 'USD', 'x', 'arjun', 'arjun')"
        )


class Faithful:
    def classify(self, text: str) -> str:
        return "RATE_RESET"

    def extract(self, doc_type: str, text: str) -> dict[str, Any]:
        q = {
            "effective_date": "16-Mar-2026",
            "period_start": "16-Mar-2026",
            "period_end": "15-Jun-2026",
            "reference_rate_pct": "5.30%",
            "spread_pct": "5.50%",
            "all_in_rate_pct": "10.80%",
            "principal": "USD 2,000,000.00",
            "interest_amount": "USD 55,200.00",
        }
        return {
            "loan_reference": "L2",
            "currency": "USD",
            "effective_date": "2026-03-16",
            "principal": "2000000.00",
            "reference_rate_pct": "5.30",
            "spread_pct": "5.50",
            "all_in_rate_pct": "10.80",
            "period_start": "2026-03-16",
            "period_end": "2026-06-15",
            "interest_amount": "55200.00",
            "evidence": [{"field": k, "quote": v} for k, v in q.items()],
        }


def test_review_decisions_resume_the_thread_and_post_once(db: str) -> None:
    from langgraph.checkpoint.postgres import PostgresSaver

    from tessera_agents.graphs.extraction import build

    doc = "doc-B-" + os.urandom(6).hex()
    n = Notice(
        "rate_reset",
        "L2",
        date(2026, 3, 16),
        rate_reset(
            Loan("L2", D("2000000.00"), D("0.0550"), "SOFR"), date(2026, 3, 16), D("0.0530")
        ),
    )
    n.stated["interest_amount"] = D("55200.00")
    pdf = render.pdf(render.markup("rate_reset", n.stated, 1))
    thread = {"configurable": {"thread_id": f"extract:{doc}"}}
    with PostgresSaver.from_conn_string(db) as saver:  # the worker: runs until the review interrupt
        saver.setup()
        paused = build(Faithful(), LOANS, checkpointer=saver).invoke({"data": pdf}, thread)
    assert "__interrupt__" in paused
    with psycopg.connect(db, autocommit=True) as conn:
        conn.execute(
            "INSERT INTO docs.review_queue (document_id, thread_id, doc_type, checks, notice)"
            " VALUES (%s, %s, 'RATE_RESET', %s::jsonb, %s::jsonb)",
            (doc, f"extract:{doc}", json.dumps(paused["checks"]), json.dumps(paused["notice"])),
        )
    app.dependency_overrides[loans] = lambda: LOANS
    client = TestClient(app)
    queue = client.get("/v1/review-queue", headers=token(client, "daniel")).json()
    assert any(
        i["document_id"] == doc and any(c["id"] == "V5" for c in i["failing"]) for i in queue
    )
    wrong = client.post(
        f"/v1/documents/{doc}/decision",
        headers=token(client, "daniel"),
        json={"action": "CORRECT", "corrections": {"interest_amount": "55200.00"}},
    )
    assert (
        wrong.json()["status"] == "IN_REVIEW"
    )  # the agent bank's figure fails again: back in the queue
    right = client.post(
        f"/v1/documents/{doc}/decision",
        headers=token(client, "daniel"),
        json={
            "action": "CORRECT",
            "corrections": {"interest_amount": "54600.00"},
            "reason": "agent bank counted 92 days",
        },
    )
    assert right.json()["status"] == "HUMAN_CORRECTED"
    app.dependency_overrides.clear()
    with psycopg.connect(db) as conn:
        posted = conn.execute(
            "SELECT amount, posting_basis, approved_by FROM credit_staging.loan_event_postings"
            " WHERE source_document_id = %s",
            (doc,),
        ).fetchall()
        assert posted == [(D("54600.0000000000"), "HUMAN_CORRECTED", "daniel")]
        events = conn.execute(
            "SELECT action, actor_id FROM audit.events WHERE entity_id = %s ORDER BY event_id",
            (doc,),
        ).fetchall()
        assert events == [("REVIEW_CORRECT", "daniel"), ("REVIEW_CORRECT", "daniel")]


def test_nav_signoff_is_maker_checker(db: str) -> None:
    """Step 20: Arjun reviews, his sign-off gets 409, the finance lead signs; HOLD needs reasons."""
    client = TestClient(app)
    day, book = "2026-03-16", "BOOK-" + os.urandom(3).hex()
    body = {"nav_version": 1, "recommendation": "SIGN_OFF"}
    assert (
        client.post(
            f"/v1/nav/{day}/{book}/signoff", json=body, headers=token(client, "finance_lead")
        ).status_code
        == 409
    )
    assert (
        client.post(
            f"/v1/nav/{day}/{book}/review", json=body, headers=token(client, "arjun")
        ).json()["status"]
        == "REVIEWED"
    )
    assert (
        client.post(
            f"/v1/nav/{day}/{book}/signoff", json=body, headers=token(client, "arjun")
        ).status_code
        == 409
    )
    ok = client.post(
        f"/v1/nav/{day}/{book}/signoff", json=body, headers=token(client, "finance_lead")
    )
    assert ok.json()["status"] == "SIGNED_OFF"
    hold = {"nav_version": 1, "recommendation": "HOLD"}
    client.post(f"/v1/nav/{day}/{book}-H/review", json=hold, headers=token(client, "arjun"))
    no_reason = client.post(
        f"/v1/nav/{day}/{book}-H/signoff", json=hold, headers=token(client, "finance_lead")
    )
    assert no_reason.status_code == 422
    with_reason = client.post(
        f"/v1/nav/{day}/{book}-H/signoff",
        headers=token(client, "finance_lead"),
        json=hold | {"override_reason": "stale price confirmed with the vendor"},
    )
    assert with_reason.json()["status"] == "SIGNED_OFF"

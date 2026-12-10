"""Ops console API (P10 step 14, 16; deep dive §11).

    uvicorn ops_api.main:app --app-dir services/ops-console/api --port 8095

A human decision on a review item RESUMES the paused extraction thread (its Postgres checkpoint);
the resumed graph re-validates and either posts (through the posting service, in this request's
transaction, with the audit row) or puts the item back in the queue. Price overrides need two
different people: the API answers 409, and the table's CHECK refuses it even for direct SQL.
"""

import csv
import json
from collections.abc import Iterator
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Any, Literal

import psycopg
from fastapi import Depends, FastAPI, HTTPException
from pydantic import BaseModel, Field

from ops_api import audit
from ops_api.auth import USERS, User, current_user, issue
from ops_api.db import dsn
from tessera_core.credit.posting import DDL as POSTING_DDL
from tessera_core.credit.posting import post_event
from tessera_core.credit.schemas import Notice
from tessera_core.credit.validation import LoanContext

LOAN_BOOK = Path(__file__).resolve().parents[4] / "data" / "seeds" / "loans_TSR-PCRD.csv"
app = FastAPI(title="Tessera ops console API", version="1.0.0")


def connection() -> Iterator[psycopg.Connection[Any]]:
    """One transaction per request: state change and audit row commit together or not at all."""
    with psycopg.connect(dsn()) as conn:
        conn.execute(POSTING_DDL)
        yield conn


def loans() -> dict[str, LoanContext]:
    """The loan book the validator checks against (stand-in until credit.loans exists)."""
    with LOAN_BOOK.open() as fh:
        return {
            r["loan_id"]: LoanContext(r["loan_id"], r["currency"], Decimal(r["principal"]))
            for r in csv.DictReader(fh)
        }


Conn = Annotated[psycopg.Connection[Any], Depends(connection)]
CurrentUser = Annotated[User, Depends(current_user)]
Loans = Annotated[dict[str, LoanContext], Depends(loans)]


class NoModel:
    """Resuming after review never calls the LLM (classify/extract already ran)."""

    def classify(self, text: str) -> str:
        raise RuntimeError("no model calls on resume")

    def extract(self, doc_type: str, text: str) -> dict[str, Any]:
        raise RuntimeError("no model calls on resume")


class Decision(BaseModel):
    action: Literal["APPROVE", "CORRECT", "REJECT"]
    corrections: dict[str, str] = Field(default_factory=dict)
    reason: str | None = None


class OverrideIn(BaseModel):
    security_id: str
    business_date: date
    price: str = Field(pattern=r"^\d{1,28}(\.\d{1,10})?$")
    currency: str
    reason: str = Field(min_length=3)


@app.post("/v1/dev/token")
def dev_token(sub: str) -> dict[str, str]:
    """Local only: a signed token for a seeded user (Phase 11: Keycloak)."""
    if sub not in USERS:
        raise HTTPException(404, "unknown user")
    return {"access_token": issue(sub)}


@app.get("/v1/review-queue")
def review_queue(conn: Conn, user: CurrentUser) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT document_id, doc_type, checks, created_at FROM docs.review_queue"
        " WHERE status = 'IN_REVIEW' ORDER BY created_at"
    ).fetchall()
    return [
        {
            "document_id": r[0],
            "doc_type": r[1],
            "failing": [c for c in r[2] if not c["passed"]],
            "created_at": r[3],
        }
        for r in rows
    ]


@app.post("/v1/documents/{document_id}/decision")
def decide(
    document_id: str, d: Decision, conn: Conn, user: CurrentUser, book: Loans
) -> dict[str, Any]:
    from langgraph.checkpoint.postgres import PostgresSaver
    from langgraph.types import Command

    from tessera_agents.graphs.extraction import build

    item = conn.execute(
        "SELECT thread_id, checks, notice FROM docs.review_queue WHERE document_id = %s"
        " AND status = 'IN_REVIEW' FOR UPDATE",
        (document_id,),
    ).fetchone()
    if item is None:
        raise HTTPException(404, "no open review item for this document")
    thread_id, before_checks, before_notice = item

    def poster(n: Notice, loan_id: str, basis: str) -> None:
        post_event(conn, n, loan_id, document_id, basis, approved_by=user.sub)  # same transaction

    with PostgresSaver.from_conn_string(dsn()) as saver:
        graph = build(NoModel(), book, checkpointer=saver, poster=poster)
        result = graph.invoke(
            Command(resume=d.model_dump()), {"configurable": {"thread_id": thread_id}}
        )
    still_open = "__interrupt__" in result
    status = "IN_REVIEW" if still_open else str(result.get("status"))
    conn.execute(
        "UPDATE docs.review_queue SET status = %s, checks = %s::jsonb WHERE document_id = %s",
        (status, json.dumps(result.get("checks", before_checks)), document_id),
    )
    audit.write(
        conn,
        user.sub,
        f"REVIEW_{d.action}",
        "document",
        document_id,
        before={
            "notice": before_notice,
            "failing": [c["id"] for c in before_checks if not c["passed"]],
        },
        after={"status": status, "corrections": d.corrections},
        reason=d.reason,
    )
    return {"document_id": document_id, "status": status}


@app.post("/v1/prices/overrides", status_code=201)
def propose_override(o: OverrideIn, conn: Conn, user: CurrentUser) -> dict[str, Any]:
    row = conn.execute(
        """INSERT INTO ops.price_overrides
               (security_id, business_date, price, currency, reason, maker_id)
           VALUES (%s, %s, %s, %s, %s, %s) RETURNING override_id""",
        (o.security_id, o.business_date, Decimal(o.price), o.currency, o.reason, user.sub),
    ).fetchone()
    if row is None:  # INSERT ... RETURNING always returns the row; this guards the type
        raise HTTPException(500, "override not stored")
    audit.write(
        conn,
        user.sub,
        "PRICE_OVERRIDE_PROPOSED",
        "price_override",
        str(row[0]),
        after=o.model_dump(mode="json"),
        reason=o.reason,
    )
    return {"override_id": row[0], "status": "PROPOSED"}


@app.post("/v1/prices/overrides/{override_id}/approve")
def approve_override(override_id: int, conn: Conn, user: CurrentUser) -> dict[str, Any]:
    row = conn.execute(
        "SELECT maker_id, status FROM ops.price_overrides WHERE override_id = %s FOR UPDATE",
        (override_id,),
    ).fetchone()
    if row is None:
        raise HTTPException(404, "no such override")
    if row[0] == user.sub:
        raise HTTPException(409, "maker-checker: the maker cannot approve their own override")
    conn.execute(
        "UPDATE ops.price_overrides SET checker_id = %s, status = 'APPROVED'"
        " WHERE override_id = %s",
        (user.sub, override_id),
    )
    audit.write(
        conn,
        user.sub,
        "PRICE_OVERRIDE_APPROVED",
        "price_override",
        str(override_id),
        before={"status": row[1]},
        after={"status": "APPROVED"},
    )
    return {"override_id": override_id, "status": "APPROVED"}


@app.get("/v1/audit")
def audit_log(conn: Conn, user: CurrentUser, entity_id: str | None = None) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT event_id, occurred_at, actor_id, action, entity_type, entity_id, before, after,"
        " reason"
        " FROM audit.events WHERE (%s::text IS NULL OR entity_id = %s) ORDER BY event_id",
        (entity_id, entity_id),
    ).fetchall()
    keys = [
        "event_id",
        "occurred_at",
        "actor_id",
        "action",
        "entity_type",
        "entity_id",
        "before",
        "after",
        "reason",
    ]
    return [dict(zip(keys, r, strict=True)) for r in rows]


class SignoffIn(BaseModel):
    nav_version: int = Field(ge=1)
    recommendation: Literal["SIGN_OFF", "SIGN_OFF_WITH_NOTES", "HOLD"] | None = None
    override_reason: str | None = None


@app.post("/v1/nav/{business_date}/{book_id}/review")
def nav_review(
    business_date: date, book_id: str, s: SignoffIn, conn: Conn, user: CurrentUser
) -> dict[str, Any]:
    """The maker: DRAFT -> REVIEWED, recording the memo's recommendation."""
    conn.execute(
        """INSERT INTO ops.nav_signoffs
               (business_date, book_id, nav_version, recommendation, status, maker_id, maker_at)
           VALUES (%s, %s, %s, %s, 'REVIEWED', %s, now())
           ON CONFLICT (business_date, book_id, nav_version) DO UPDATE
               SET status = 'REVIEWED', maker_id = EXCLUDED.maker_id, maker_at = now(),
                   recommendation = EXCLUDED.recommendation
               WHERE ops.nav_signoffs.status = 'DRAFT'""",
        (business_date, book_id, s.nav_version, s.recommendation, user.sub),
    )
    audit.write(
        conn,
        user.sub,
        "NAV_REVIEWED",
        "nav",
        f"{business_date}/{book_id}/v{s.nav_version}",
        after={"recommendation": s.recommendation},
    )
    return {"status": "REVIEWED"}


@app.post("/v1/nav/{business_date}/{book_id}/signoff")
def nav_signoff(
    business_date: date, book_id: str, s: SignoffIn, conn: Conn, user: CurrentUser
) -> dict[str, Any]:
    """The checker: REVIEWED -> SIGNED_OFF, never by the maker; HOLD needs a written reason."""
    row = conn.execute(
        "SELECT status, maker_id, recommendation FROM ops.nav_signoffs"
        " WHERE business_date = %s AND book_id = %s AND nav_version = %s FOR UPDATE",
        (business_date, book_id, s.nav_version),
    ).fetchone()
    if row is None or row[0] != "REVIEWED":
        raise HTTPException(409, "the NAV must be REVIEWED by a maker first")
    if row[1] == user.sub:
        raise HTTPException(409, "maker-checker: the maker cannot sign off their own review")
    if row[2] == "HOLD" and not s.override_reason:
        raise HTTPException(
            422, "the memo recommends HOLD: signing off needs a written override reason"
        )
    conn.execute(
        "UPDATE ops.nav_signoffs SET status = 'SIGNED_OFF', checker_id = %s, checker_at = now(),"
        " override_reason = %s WHERE business_date = %s AND book_id = %s AND nav_version = %s",
        (user.sub, s.override_reason, business_date, book_id, s.nav_version),
    )
    audit.write(
        conn,
        user.sub,
        "NAV_SIGNED_OFF",
        "nav",
        f"{business_date}/{book_id}/v{s.nav_version}",
        before={"status": "REVIEWED"},
        after={"status": "SIGNED_OFF"},
        reason=s.override_reason,
    )
    conn.commit()  # sign-off and audit row first; only then tell the books (P10 §11)
    from ops_api.airflow_trigger import trigger_signoff_apply

    apply = trigger_signoff_apply(business_date, book_id, s.nav_version, row[1], user.sub)
    return {"status": "SIGNED_OFF", "apply": apply}


class BreakDecision(BaseModel):
    action: Literal["APPROVE", "REJECT"]
    reason: str | None = None
    edited: dict[str, Any] | None = None  # the same action with changed fields, e.g. a clear date


class NoFacts:
    """Resuming at the approval never re-reads evidence: the proposal was proven already."""

    def top2(self, b: Any) -> list[str]:
        raise RuntimeError("no hypotheses on resume")

    def unsettled_trades(self, b: Any) -> list[Any]:
        raise RuntimeError("no evidence on resume")

    def splits(self, b: Any) -> list[Any]:
        raise RuntimeError("no evidence on resume")


@app.get("/v1/breaks/proposals")
def break_proposals(conn: Conn, user: CurrentUser) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT break_id, business_date, cause, proposal, created_at FROM ops.break_proposals"
        " WHERE status = 'PROPOSED_FIX' ORDER BY created_at"
    ).fetchall()
    return [
        {
            "break_id": r[0],
            "business_date": r[1],
            "cause": r[2],
            "proposal": r[3],
            "created_at": r[4],
        }
        for r in rows
    ]


@app.post("/v1/breaks/{break_id}/decision")
def break_decision(
    break_id: str, d: BreakDecision, conn: Conn, user: CurrentUser
) -> dict[str, Any]:
    """Approve (executes once, through the action ledger) or reject; resumes the agent's thread."""
    from langgraph.checkpoint.postgres import PostgresSaver
    from langgraph.types import Command

    from ops_api.break_actions import ActionLedger
    from tessera_agents.graphs.break_investigation import build  # needs PYTHONPATH=pipelines

    if "ops_analyst" not in user.roles:
        raise HTTPException(403, "break fixes are approved by an ops analyst")
    item = conn.execute(
        "SELECT thread_id, proposal FROM ops.break_proposals WHERE break_id = %s"
        " AND status = 'PROPOSED_FIX' FOR UPDATE",
        (break_id,),
    ).fetchone()
    if item is None:
        raise HTTPException(404, "no open proposal for this break")
    thread_id, proposal = item
    if d.edited and d.edited.get("action") != proposal["proposal"]["action"]:
        raise HTTPException(422, "an edit may change the action's fields, not the action")
    if d.action == "REJECT" and not d.reason:
        raise HTTPException(422, "a rejection needs a reason (it becomes a training label)")
    resume = {"action": d.action, "approver": user.sub, "edited": d.edited}
    with PostgresSaver.from_conn_string(dsn()) as saver:
        graph = build(NoFacts(), NoFacts(), ActionLedger(conn, break_id), checkpointer=saver)
        result = graph.invoke(Command(resume=resume), {"configurable": {"thread_id": thread_id}})
    status = "EXECUTED" if result.get("status") == "EXECUTED" else "REJECTED"
    conn.execute(
        "UPDATE ops.break_proposals SET status = %s, decided_by = %s, decided_at = now(),"
        " reason = %s WHERE break_id = %s",
        (status, user.sub, d.reason, break_id),
    )
    audit.write(
        conn,
        user.sub,
        "BREAK_FIX_APPROVED" if status == "EXECUTED" else "BREAK_FIX_REJECTED",
        "break",
        break_id,
        before={"status": "PROPOSED_FIX", "proposal": proposal["proposal"]},
        after={"status": status, "edited": d.edited, "result": result.get("result")},
        reason=d.reason,
    )
    return {"status": status, "result": result.get("result")}


from ops_api import ui  # noqa: E402 (the UI imports endpoint functions defined above)

app.include_router(ui.router)

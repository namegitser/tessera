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

"""Minimal ops console UI (P10 §11, leftover): server-rendered pages over the SAME API functions.

    uvicorn ops_api.main:app --app-dir services/ops-console/api --port 8095   ->  http://localhost:8095/ui

Deliberately thin (owner decision: minimal UI, just enough to understand and interact). Every
button calls the existing endpoint function (decide, nav_review, nav_signoff), so the same
transaction, maker-checker rules and audit rows apply; nothing is reimplemented here.
Login is the local dev identity (a signed token in a cookie); Keycloak replaces it later.
"""

import json
import os
from datetime import date
from pathlib import Path
from typing import Annotated, Any

import psycopg
from fastapi import APIRouter, Depends, Form, HTTPException, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.templating import Jinja2Templates

from ops_api.auth import USERS, User, current_user, issue

router = APIRouter(prefix="/ui", include_in_schema=False)
templates = Jinja2Templates(directory=str(Path(__file__).with_name("templates")))
LANGFUSE_UI = (
    os.environ.get("LANGFUSE_HOST", "http://localhost:3002") + "/project/tessera-agents/traces/"
)


def ui_user(request: Request) -> User:
    token = request.cookies.get("tessera_token")
    if not token:
        raise HTTPException(303, headers={"Location": "/ui/login"})
    return current_user(f"Bearer {token}")


UiUser = Annotated[User, Depends(ui_user)]


def _conn() -> Any:
    from ops_api.main import connection

    return connection()


def _page(request: Request, name: str, **ctx: Any) -> HTMLResponse:
    return templates.TemplateResponse(request, name, ctx)


@router.get("/login", response_class=HTMLResponse)
def login_page(request: Request) -> HTMLResponse:
    return _page(request, "login.html", users=USERS)


@router.post("/login")
def login(sub: Annotated[str, Form()]) -> RedirectResponse:
    if sub not in USERS:
        raise HTTPException(404, "unknown user")
    resp = RedirectResponse("/ui", status_code=303)
    resp.set_cookie("tessera_token", issue(sub), httponly=True, samesite="strict")
    return resp


@router.get("", response_class=HTMLResponse)
def home(request: Request, user: UiUser) -> HTMLResponse:
    for conn in _conn():
        counts = {
            "review": conn.execute(
                "SELECT count(*) FROM docs.review_queue WHERE status = 'IN_REVIEW'"
            ).fetchone()[0],
            "nav_pending": conn.execute(
                "SELECT count(*) FROM ops.nav_signoffs WHERE status <> 'SIGNED_OFF'"
            ).fetchone()[0],
            "runs_24h": conn.execute(
                "SELECT count(*) FROM agent.runs WHERE started_at > now() - interval '1 day'"
            ).fetchone()[0],
        }
    return _page(request, "home.html", user=user, counts=counts)


@router.get("/review", response_class=HTMLResponse)
def review_list(request: Request, user: UiUser) -> HTMLResponse:
    from ops_api.main import review_queue

    for conn in _conn():
        items = review_queue(conn, user)
    return _page(request, "review.html", user=user, items=items)


@router.get("/review/{document_id}", response_class=HTMLResponse)
def review_item(
    request: Request, document_id: str, user: UiUser, error: str | None = None
) -> HTMLResponse:
    for conn in _conn():
        row = conn.execute(
            "SELECT doc_type, checks, notice, status FROM docs.review_queue WHERE document_id = %s",
            (document_id,),
        ).fetchone()
    if row is None:
        raise HTTPException(404, "no such document")
    return _page(
        request,
        "review_item.html",
        user=user,
        document_id=document_id,
        doc_type=row[0],
        checks=row[1],
        notice=json.dumps(row[2], indent=2, default=str),
        status=row[3],
        error=error,
    )


@router.post("/review/{document_id}")
def review_decide(
    document_id: str,
    user: UiUser,
    action: Annotated[str, Form()],
    reason: Annotated[str, Form()] = "",
    corrections: Annotated[str, Form()] = "",
) -> RedirectResponse:
    from ops_api.main import Decision, decide, loans

    try:
        fixes = dict(line.split("=", 1) for line in corrections.splitlines() if "=" in line)
        for conn in _conn():
            decide(
                document_id,
                Decision(action=action, corrections=fixes, reason=reason or None),
                conn,
                user,
                loans(),
            )
    except (HTTPException, ValueError) as e:
        detail = getattr(e, "detail", str(e))
        return RedirectResponse(f"/ui/review/{document_id}?error={detail}", status_code=303)
    return RedirectResponse("/ui/review", status_code=303)


@router.get("/nav", response_class=HTMLResponse)
def nav_page(request: Request, user: UiUser, error: str | None = None) -> HTMLResponse:
    for conn in _conn():
        rows = conn.execute(
            "SELECT s.business_date, s.book_id, s.nav_version, s.recommendation, s.status,"
            " s.maker_id, s.checker_id, s.override_reason,"
            " m.body, m.floor, m.faithfulness_ok, m.unsupported_numbers"  # the agent's memo
            " FROM ops.nav_signoffs s LEFT JOIN ops.nav_memos m USING (business_date, book_id,"
            " nav_version) ORDER BY s.business_date DESC, s.book_id LIMIT 50"
        ).fetchall()
    return _page(request, "nav.html", user=user, rows=rows, error=error)


@router.post("/nav")
def nav_action(
    user: UiUser,
    step: Annotated[str, Form()],
    business_date: Annotated[date, Form()],
    book_id: Annotated[str, Form()],
    nav_version: Annotated[int, Form()],
    recommendation: Annotated[str, Form()] = "",
    override_reason: Annotated[str, Form()] = "",
) -> RedirectResponse:
    from ops_api.main import SignoffIn, nav_review, nav_signoff

    s = SignoffIn(
        nav_version=nav_version,
        recommendation=recommendation or None,
        override_reason=override_reason or None,
    )
    try:
        for conn in _conn():
            (nav_review if step == "review" else nav_signoff)(business_date, book_id, s, conn, user)
    except HTTPException as e:
        return RedirectResponse(f"/ui/nav?error={e.detail}", status_code=303)
    return RedirectResponse("/ui/nav", status_code=303)


@router.get("/audit", response_class=HTMLResponse)
def audit_page(request: Request, user: UiUser) -> HTMLResponse:
    from ops_api.main import audit_log

    for conn in _conn():
        events = audit_log(conn, user)[-100:][::-1]
    return _page(request, "audit.html", user=user, events=events)


@router.get("/runs", response_class=HTMLResponse)
def runs_page(request: Request, user: UiUser) -> HTMLResponse:
    for conn in _conn():
        try:
            rows = conn.execute(
                "SELECT started_at, agent, subject, status, llm_calls, model_ids,"
                " tokens_in + tokens_out, latency_ms,"
                " langfuse_trace_id, error FROM agent.runs ORDER BY started_at DESC LIMIT 100"
            ).fetchall()
        except psycopg.errors.UndefinedTable:
            rows = []
    return _page(request, "runs.html", user=user, rows=rows, langfuse=LANGFUSE_UI)


@router.get("/breaks", response_class=HTMLResponse)
def breaks_page(request: Request, user: UiUser, error: str | None = None) -> HTMLResponse:
    for conn in _conn():
        rows = conn.execute(
            "SELECT break_id, business_date, cause, proposal, status, decided_by, reason"
            " FROM ops.break_proposals ORDER BY status <> 'PROPOSED_FIX', created_at DESC LIMIT 100"
        ).fetchall()
    return _page(request, "breaks.html", user=user, rows=rows, error=error)


@router.post("/breaks")
def breaks_decide(
    user: UiUser,
    break_id: Annotated[str, Form()],
    action: Annotated[str, Form()],
    reason: Annotated[str, Form()] = "",
) -> RedirectResponse:
    from ops_api.main import BreakDecision, break_decision

    try:
        for conn in _conn():
            break_decision(
                break_id, BreakDecision(action=action, reason=reason or None), conn, user
            )
    except HTTPException as e:
        return RedirectResponse(f"/ui/breaks?error={e.detail}", status_code=303)
    return RedirectResponse("/ui/breaks", status_code=303)

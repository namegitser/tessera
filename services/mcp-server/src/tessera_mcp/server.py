"""Tessera MCP server: 10 read-only tools, 3 resources, 2 prompts (blueprint §10; P11 deep dive §2).

A thin adapter: each tool is a few lines over tessera_core.queries, the same read path the
agents and the console use. Around every call: a rate-limit check (per user and rate class),
entitlement errors turned into isError results the model can explain, and one audit row
(caller, tool, redacted params, row count, latency, status).

Run:
    TESSERA_MCP_USER=meera uv run tessera-mcp   # stdio: one dev user per process
    uv run tessera-mcp --http                   # Streamable HTTP on :8000/mcp, stateless,
                                                # Keycloak bearer tokens (aud, iss, exp, scopes)
TESSERA_MCP_BACKEND=trino reads through Trino as the user (agent_views); default: Iceberg direct.
"""

import json
import os
import sys
import time
import uuid
from collections.abc import Callable
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal, Protocol, TypeVar

import yaml
from mcp.server.auth.provider import AccessToken, TokenVerifier
from mcp.server.auth.settings import AuthSettings
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations

from tessera_core import queries, semantic
from tessera_core.entitlements import Caller, NotEntitledError
from tessera_core.queries.backend import Backend
from tessera_core.queries.sql import VIEWS, SqlRejectedError, query_data
from tessera_core.telemetry import trace_id_hex, tracer

F = TypeVar("F", bound=Callable[..., Any])
REPO = Path(__file__).resolve().parents[4]
READ_ONLY = ToolAnnotations(
    read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=False
)
RATE_PER_MIN = {
    "lookup": 60,
    "search": 30,
    "query": 10,
    "heavy": 2,
}  # design addition, starting values
GLOSSARY = yaml.safe_load(Path(__file__).with_name("glossary.yaml").read_text())
SQL_VERBS = {
    "SELECT",
    "WITH",
    "INSERT",
    "UPDATE",
    "DELETE",
    "MERGE",
    "DROP",
    "CREATE",
    "ALTER",
    "TRUNCATE",
    "CALL",
    "GRANT",
    "REVOKE",
    "SHOW",
    "DESCRIBE",
    "EXPLAIN",
    "USE",
    "SET",
}
TOOL_SCOPE = {"query_data": "query:data", "search_documents": "read:documents"}  # else read:data
# Who is calling, per request: (caller, the backend to read with, token scopes or None for stdio).
Identity = Callable[[], tuple[Caller, "Backend", frozenset[str] | None]]


class Limiter(Protocol):
    def retry_after(self, sub: str, rate_class: str) -> int | None: ...  # seconds, None = allowed


class Auditor(Protocol):
    def record(self, row: dict[str, Any]) -> None: ...


class MemoryLimiter:
    def __init__(self) -> None:
        self.counts: dict[tuple[str, str, int], int] = {}

    def retry_after(self, sub: str, rate_class: str) -> int | None:
        minute = int(time.time() // 60)
        key = (sub, rate_class, minute)
        self.counts[key] = self.counts.get(key, 0) + 1
        return None if self.counts[key] <= RATE_PER_MIN[rate_class] else 60 - int(time.time() % 60)


class MemoryAuditor:
    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []

    def record(self, row: dict[str, Any]) -> None:
        self.rows.append(row)


def _row_count(result: Any) -> int:
    if isinstance(result, dict):
        for k in ("total_rows", "row_count"):
            if k in result:
                return int(result[k])
        return len(result.get("rows") or result.get("events") or []) or 1
    return 0


def _redact(params: dict[str, Any]) -> dict[str, Any]:
    """Parameters for the audit row: values truncated; SQL kept (it is the point of the audit)."""
    return {k: (str(v)[:500] if v is not None else None) for k, v in params.items()}


def build(
    caller: Caller | None,
    backend: Backend | None,
    limiter: Limiter | None = None,
    audit: Auditor | None = None,
    lineage: Callable[[str], dict[str, Any]] | None = None,
    transport: str = "stdio",
    identity: Identity | None = None,
    auth: tuple[TokenVerifier, AuthSettings] | None = None,
    search: Callable[[Caller, str, dict[str, str]], dict[str, Any]] | None = None,
    copilot: Callable[[Caller, Backend, str], dict[str, Any]] | None = None,
) -> MCPServer:
    """stdio: a fixed caller and backend. HTTP: `identity` resolves them from each request's
    token."""
    limiter = limiter or MemoryLimiter()
    audit = audit or MemoryAuditor()

    def who() -> tuple[Caller, Backend, frozenset[str] | None]:
        if identity is not None:
            return identity()
        assert caller is not None and backend is not None  # noqa: S101 (stdio wiring invariant)
        return caller, backend, None

    mcp = MCPServer(
        name="tessera",
        instructions=(
            "Tessera is an investment data platform for one master fund (TSR-MASTER) with three "
            "books: TSR-USLS, TSR-INEQ, TSR-PCRD. Tools are read-only and entitlement-checked: a "
            "'not entitled' error means this user may not see that fund or book; say so, do not "
            "guess. Money is returned as strings in USD (base) unless a field says local. Quote "
            "numbers exactly as returned and always state a NAV's status."
        ),
        token_verifier=auth[0] if auth else None,
        auth=auth[1] if auth else None,
    )

    def call(
        tool: str,
        rate_class: str,
        params: dict[str, Any],
        fn: Callable[[Caller, Backend], dict[str, Any]],
    ) -> dict[str, Any]:
        with tracer.start_as_current_span(f"mcp.tool.{tool}") as span:
            span.set_attribute("tessera.tool", tool)
            return _call(span, tool, rate_class, params, fn)

    def _call(
        span: Any,
        tool: str,
        rate_class: str,
        params: dict[str, Any],
        fn: Callable[[Caller, Backend], dict[str, Any]],
    ) -> dict[str, Any]:
        started = time.perf_counter()
        c, b, scopes = who()
        span.set_attribute("tessera.caller", c.sub)  # a user id, never a name
        row: dict[str, Any] = {
            "call_id": str(uuid.uuid4()),
            "user_sub": c.sub,
            "transport": transport,
            "tool": tool,
            "params_redacted": _redact(params),
            "row_count": 0,
        }
        try:
            needed = TOOL_SCOPE.get(tool, "read:data")
            if scopes is not None and needed not in scopes:
                row |= {"status": "ERROR", "error_code": "INSUFFICIENT_SCOPE"}
                raise ToolError(f"the token lacks scope {needed}, which {tool} requires")
            wait = limiter.retry_after(c.sub, rate_class)
            if wait is not None:
                row |= {"status": "ERROR", "error_code": "RATE_LIMITED"}
                raise ToolError(
                    f"rate limit for {rate_class} tools ({RATE_PER_MIN[rate_class]}/min) reached; "
                    f"retry after {wait} s"
                )
            result = fn(c, b)
            row |= {"status": "OK", "row_count": _row_count(result)}
            return result
        except (
            NotEntitledError,
            queries.NotFoundError,
            SqlRejectedError,
            LookupError,
            ValueError,
        ) as e:
            code = {NotEntitledError: "NOT_ENTITLED", SqlRejectedError: "SQL_REJECTED"}.get(
                type(e), type(e).__name__.upper()
            )
            row |= {"status": "ERROR", "error_code": code}
            raise ToolError(str(e)) from e
        finally:
            row["latency_ms"] = int((time.perf_counter() - started) * 1000)
            row["trace_id"] = trace_id_hex()
            span.set_attribute("tessera.status", row.get("status", "OK"))
            audit.record(row)

    def tool(title: str, name: str | None = None) -> Callable[[F], F]:
        return mcp.tool(name=name, title=title, annotations=READ_ONLY, structured_output=True)

    @tool("Fund NAV")
    def get_nav(
        fund_id: str, start_date: date, end_date: date, share_class: str | None = None
    ) -> dict[str, Any]:
        """Daily NAV of a fund per share class: nav and nav_per_share (USD, strings),
        shares_outstanding, nav_status (DRAFT | REVIEWED | SIGNED_OFF | RESTATED; only SIGNED_OFF is
        official, always say the status), nav_version and daily_return (a percentage). NAV is struck
        at fund level (TSR-MASTER), so it needs a whole-fund entitlement. Example:
        get_nav("TSR-MASTER", "2026-03-16", "2026-03-16")."""
        p = {
            "fund_id": fund_id,
            "start_date": start_date,
            "end_date": end_date,
            "share_class": share_class,
        }
        return call(
            "get_nav",
            "lookup",
            p,
            lambda c, b: queries.get_nav(c, b, fund_id, start_date, end_date, share_class),
        )

    @tool("Positions of a book")
    def get_positions(
        book_id: Literal["TSR-USLS", "TSR-INEQ", "TSR-PCRD"], business_date: date
    ) -> dict[str, Any]:
        """End-of-day positions of one book: security_id, asset_class, quantity, currency,
        market_value_local (in the position currency), market_value_base (USD) and weight in the
        book (by base MV), largest first, plus total_market_value_base. Sum only *_base across
        books. Example: get_positions("TSR-PCRD", "2026-03-17")."""
        p = {"book_id": book_id, "business_date": business_date}
        return call(
            "get_positions",
            "lookup",
            p,
            lambda c, b: queries.get_positions(c, b, book_id, business_date),
        )

    @tool("Explain P&L")
    def explain_pnl(business_date: date, book_id: str | None = None) -> dict[str, Any]:
        """P&L attribution for a date: totals per component (e.g. price, fx, income, fees), the
        total (USD) and the top five security contributors. Omit book_id for the whole fund (needs a
        fund-level entitlement). Example: explain_pnl("2026-03-16")."""
        p = {"business_date": business_date, "book_id": book_id}
        return call(
            "explain_pnl",
            "lookup",
            p,
            lambda c, b: queries.explain_pnl(c, b, business_date, book_id),
        )

    @tool("Risk metrics")
    def get_risk(
        book_id: str, business_date: date, metric: Literal["VAR", "EXPOSURES"] = "VAR"
    ) -> dict[str, Any]:
        """Risk for a book (or "FUND" for the whole fund) on a date. metric=VAR: var_base and
        es_975_base (USD, positive = loss) with method, confidence, horizon and model version.
        metric=EXPOSURES: per-security market_value_base, beta_mkt, spread_duration, principal and
        undrawn commitment. Example: get_risk("TSR-PCRD", "2026-03-17", "EXPOSURES")."""
        p = {"book_id": book_id, "business_date": business_date, "metric": metric}
        return call(
            "get_risk",
            "lookup",
            p,
            lambda c, b: queries.get_risk(c, b, book_id, business_date, metric),
        )

    @tool("Stress test")
    def run_stress_test(
        book_id: str, business_date: date, scenario_id: str | None = None
    ) -> dict[str, Any]:
        """Stress-test losses for a book (or "FUND") on a date from the risk engine's daily scenario
        run: rows per scenario and security with pnl_base (USD, negative = loss) and the shocks
        applied, plus total_loss_by_scenario. Omit scenario_id for every scenario. Example:
        run_stress_test("TSR-PCRD", "2026-03-17")."""
        p = {"book_id": book_id, "business_date": business_date, "scenario_id": scenario_id}
        return call(
            "run_stress_test",
            "heavy",
            p,
            lambda c, b: queries.run_stress_test(c, b, book_id, business_date, scenario_id),
        )

    @tool("Reconciliation breaks")
    def list_breaks(
        business_date: date | None = None,
        status: Literal["OPEN", "CLEARED"] | None = None,
        book_id: str | None = None,
        counterparty_id: str | None = None,
        min_amount: Decimal | None = None,
        min_age_days: int | None = None,
    ) -> dict[str, Any]:
        """Reconciliation breaks you are entitled to (latest date if business_date is omitted),
        largest first: recon_type, break_type, book, counterparty, quantities, diff_base and
        abs_diff_base (USD), status, age_bd (business days), the rule's cause hint and the
        classifier's predicted_cause with its probability. min_amount filters on
        abs_diff_base. Example:
        list_breaks(status="OPEN", min_amount=10000)."""
        p = {
            "business_date": business_date,
            "status": status,
            "book_id": book_id,
            "counterparty_id": counterparty_id,
            "min_amount": min_amount,
            "min_age_days": min_age_days,
        }
        return call(
            "list_breaks",
            "lookup",
            p,
            lambda c, b: queries.list_breaks(
                c,
                b,
                business_date,
                status,
                book_id,
                counterparty_id,
                min_amount,
                min_age_days,
            ),
        )

    @tool("Loan details")
    def get_loan(loan_id: str) -> dict[str, Any]:
        """One private-credit loan (book TSR-PCRD): latest exposure (principal outstanding, undrawn
        commitment, spread duration), posted events (drawdowns, repayments, PIK, fees; each with its
        source document and approver) and rate resets (reference rate, spread, floor, all-in rate,
        interest). Example: get_loan("L1")."""
        return call(
            "get_loan",
            "lookup",
            {"loan_id": loan_id},
            lambda c, b: queries.get_loan(c, b, loan_id),
        )

    @tool("Search documents")
    def search_documents(
        query: str,
        doc_type: Literal["RATE_RESET", "DRAWDOWN", "REPAYMENT", "FEE", "PIK"] | None = None,
        loan_id: str | None = None,
    ) -> dict[str, Any]:
        """Hybrid search over agent-bank loan notices (keyword BM25 + semantic vectors, fused by
        reciprocal rank): up to 10 passages, each with document_id, page range, a header like
        [Loan LN-PCRD-021 · AGENT-ONE · RATE_RESET · 2026-03-16 · p.1], a quote and which
        retrievers matched. Pass loan_id (e.g. "LN-PCRD-021") when the question names a loan:
        semantic search alone ranks other loans' similar notices highly. Only documents of books
        you are entitled to are searched. Cite the document_id and page when you use a passage.
        Example: search_documents("rate reset SOFR March 2026", loan_id="LN-PCRD-021")."""

        def run(c: Caller, b: Backend) -> dict[str, Any]:
            if search is None:
                raise LookupError("document search is not configured (start the ai profile)")
            return search(c, query, {"doc_type": doc_type or "", "loan_id": loan_id or ""})

        return call(
            "search_documents",
            "search",
            {"query": query, "doc_type": doc_type, "loan_id": loan_id},
            run,
        )

    @tool("Query data (SQL)", name="query_data")
    def query_data_tool(sql: str) -> dict[str, Any]:
        """Run ONE read-only SELECT over the allow-listed views (read tessera://catalog for their
        columns): agent_views.nav_daily, agent_views.breaks, agent_views.positions_daily,
        agent_views.pnl_attribution, agent_views.var_results, agent_views.stress_results. Each view
        holds only rows you are entitled to. At most 1,000 rows; returns rows, row_count, truncated
        and the SQL used. A plain-English question instead of SQL goes to Tessera's analyst copilot
        (it writes the SQL from the semantic catalog and answers with sources). Example:
        query_data("SELECT book_id, count(*) AS n FROM agent_views.breaks GROUP BY book_id")."""

        def run(c: Caller, b: Backend) -> dict[str, Any]:
            first = (sql.split() or [""])[0].upper()
            if first in SQL_VERBS:  # any SQL (even DELETE) goes to the guard, which rejects it
                return query_data(c, b, sql)
            if copilot is None:
                raise LookupError(
                    "natural-language questions need the copilot model, which is off (no API "
                    "key, or no passing eval: `python -m tessera_agents.evals.records check`). "
                    "Pass a SELECT over the views in tessera://catalog instead."
                )
            return copilot(c, b, sql)

        return call("query_data", "query", {"sql": sql}, run)

    @tool("Data lineage")
    def get_lineage(dataset: str) -> dict[str, Any]:
        """Upstream jobs and datasets that produce a table, from the lineage service
        (OpenLineage/Marquez), with the jobs that write each one. Returns an error if the lineage
        service is not running. Example: get_lineage("ops_mart.fact_nav_daily")."""

        def fetch(c: Caller, b: Backend) -> dict[str, Any]:
            if lineage is None:
                raise LookupError("lineage service not configured")
            return lineage(dataset)

        return call("get_lineage", "lookup", {"dataset": dataset}, fetch)

    @mcp.resource(
        "tessera://funds",
        name="funds",
        description="Funds and books this user may see",
        mime_type="application/json",
    )
    def funds() -> str:
        me, _, _ = who()
        books = [b for b, f in queries.BOOKS.items() if me.allows(f, b)]
        return json.dumps(
            {
                "user": me.sub,
                "funds": sorted({f for f, _ in me.grants}),
                "fund_level_access": me.allows(queries.FUND),
                "books": books,
            }
        )

    @mcp.resource(
        "tessera://glossary",
        name="glossary",
        description="Domain terms",
        mime_type="application/json",
    )
    def glossary() -> str:
        return json.dumps(GLOSSARY)

    @mcp.resource(
        "tessera://catalog",
        name="catalog",
        mime_type="application/json",
        description=(
            "Semantic catalog of the allow-listed views: grain, caveats, synonyms, and each "
            "column's meaning, unit and currency basis"
        ),
    )
    def catalog() -> str:
        """Meaning, units and currency basis per column (analytics/semantic + contracts)."""
        return json.dumps(semantic.public(semantic.load(), set(VIEWS)))

    @mcp.prompt(name="daily_nav_review", description="Review a day's NAV with P&L and breaks")
    def daily_nav_review(business_date: str, book_id: str = "FUND") -> str:
        return (
            f"Review the NAV of TSR-MASTER on {business_date} (focus: {book_id}). Call get_nav, "
            f"then explain_pnl, then list_breaks for that date. Quote only numbers returned by "
            f"tools, state the NAV status, and list open questions for the fund accountant."
        )

    @mcp.prompt(name="loan_summary", description="Summarise one private-credit loan")
    def loan_summary(loan_id: str) -> str:
        return (
            f"Summarise loan {loan_id}: call get_loan, then get_risk for TSR-PCRD with metric "
            f"EXPOSURES. Give principal, rate terms, recent events with their source documents, "
            f"and risks. Quote only numbers returned by tools."
        )

    return mcp


class RedisLimiter:  # pragma: no cover (live Redis; specced through MemoryLimiter)
    def __init__(self, url: str) -> None:
        import redis

        self.r = redis.Redis.from_url(url)

    def retry_after(self, sub: str, rate_class: str) -> int | None:
        """Fixed one-minute window per (user, class). Fails open if Redis is down: a rate limit
        protects capacity, not data (entitlements still apply); the error is logged."""
        minute = int(time.time() // 60)
        key = f"mcp:rl:{sub}:{rate_class}:{minute}"
        try:
            n = self.r.incr(key)
            if n == 1:
                self.r.expire(key, 120)
        except Exception as e:  # noqa: BLE001
            print(
                f"rate limiter unavailable ({e}); allowing", file=sys.stderr
            )  # stdout is the protocol
            return None
        return None if int(n) <= RATE_PER_MIN[rate_class] else 60 - int(time.time() % 60)


AUDIT_DDL = """
CREATE SCHEMA IF NOT EXISTS audit;
CREATE TABLE IF NOT EXISTS audit.mcp_calls (
    call_id uuid PRIMARY KEY, at timestamptz NOT NULL DEFAULT now(), user_sub text NOT NULL,
    client_id text, transport text NOT NULL, tool text NOT NULL, params_redacted jsonb NOT NULL,
    row_count int NOT NULL, latency_ms int NOT NULL, status text NOT NULL, error_code text,
    trace_id text
);
"""


class PgAuditor:  # pragma: no cover (live Postgres)
    def __init__(self, conn: Any) -> None:
        self.conn = conn
        conn.execute(AUDIT_DDL)

    def record(self, row: dict[str, Any]) -> None:
        self.conn.execute(
            "INSERT INTO audit.mcp_calls (call_id, user_sub, transport, tool, params_redacted, "
            "row_count, latency_ms, status, error_code, trace_id) VALUES (%s, %s, %s, %s, %s, %s, "
            "%s, %s, %s, %s)",
            (
                row["call_id"],
                row["user_sub"],
                row["transport"],
                row["tool"],
                json.dumps(row["params_redacted"]),
                row["row_count"],
                row["latency_ms"],
                row["status"],
                row.get("error_code"),
                row.get("trace_id"),
            ),
        )


def marquez_lineage(
    base: str,
) -> Callable[[str], dict[str, Any]]:  # pragma: no cover (live Marquez)
    def fetch(dataset: str) -> dict[str, Any]:
        import httpx

        try:
            hits = httpx.get(
                f"{base}/api/v1/search", params={"q": dataset, "filter": "DATASET"}, timeout=3
            ).json()
        except httpx.HTTPError as e:
            raise LookupError(
                f"lineage service not reachable at {base} (start the obs profile)"
            ) from e
        if not hits.get("results"):
            raise LookupError(f"no lineage recorded for {dataset}")
        node = hits["results"][0]["nodeId"]
        graph = httpx.get(
            f"{base}/api/v1/lineage", params={"nodeId": node, "depth": 5}, timeout=5
        ).json()["graph"]
        return {
            "dataset": dataset,
            "node": node,
            "upstream": sorted(n["id"] for n in graph if n["id"] != node),
        }

    return fetch


class KeycloakVerifier:
    """Validates a Keycloak access token (blueprint §12.1; P11 deep dive §7): RS256 signature
    against the realm's JWKS (keys cached, refetched on an unknown kid), issuer, expiry, and an
    audience that names THIS server (tessera-mcp): a token minted for another API is refused.
    The user's token is never passed on downstream (no confused deputy): Trino gets the username."""

    def __init__(self, issuer: str, audience: str = "tessera-mcp") -> None:
        import jwt

        self.issuer, self.audience = issuer, audience
        self.jwks = jwt.PyJWKClient(f"{issuer}/protocol/openid-connect/certs", cache_keys=True)

    async def verify_token(self, token: str) -> AccessToken | None:
        import jwt

        try:
            key = self.jwks.get_signing_key_from_jwt(token).key
            claims = jwt.decode(
                token,
                key,
                algorithms=["RS256"],
                audience=self.audience,
                issuer=self.issuer,
                options={"require": ["exp", "iss", "aud", "sub"]},
            )
        except jwt.PyJWTError:
            return None  # the middleware answers 401 with WWW-Authenticate
        return AccessToken(
            token=token,
            client_id=claims.get("azp", ""),
            scopes=claims.get("scope", "").split(),
            expires_at=claims["exp"],
            resource=self.audience,
            subject=claims["sub"],
            claims=claims,
        )


def hybrid_search(
    conn: Any,
) -> Callable[[Caller, str, dict[str, str]], dict[str, Any]]:  # pragma: no cover
    """Elasticsearch + pgvector + the local embedding model, created on the first search."""
    parts: dict[str, Any] = {}

    def run(caller: Caller, query: str, filters: dict[str, str]) -> dict[str, Any]:
        import httpx

        from tessera_core.search import hybrid
        from tessera_core.search.embed import FastEmbedder
        from tessera_core.search.stores import ElasticStore, VectorStore

        if not parts:
            parts.update(es=ElasticStore(), vec=VectorStore(conn), embed=FastEmbedder())
        try:
            return hybrid.search(caller, query, parts["es"], parts["vec"], parts["embed"], filters)
        except httpx.HTTPError as e:
            raise LookupError("document search unavailable: Elasticsearch not reachable") from e

    return run


def guarded_ask(
    run_copilot: Callable[[Caller, Backend, str, str], dict[str, Any]],
    classify: Any,
    scan: Any,
    cache: Any = None,
) -> Callable[[Caller, Backend, str], dict[str, Any]]:
    """query_data's plain-English path through the P13 request pipeline (verification pass, F6):
    input guard -> entitlement-scoped cache -> copilot -> output guard (Presidio) -> store only
    cited, unmodified answers. Rows come from the copilot's own run; a cache hit returns the
    cached answer and its sources (the SQL), not rows."""
    from tessera_agents.graphs.request_pipeline import build as build_pipeline

    def ask(caller: Caller, backend: Backend, question: str) -> dict[str, Any]:
        ran: dict[str, Any] = {}

        def agent(c: Caller, q: str, alias: str) -> dict[str, Any]:
            out = run_copilot(c, backend, q, alias)
            ran["out"] = out
            return out

        state = build_pipeline(agent, classify=classify, scan=scan, cache=cache).invoke(
            {"caller": caller, "question": question}
        )
        out = ran.get("out") or {}
        result = out.get("result") or {}
        status = (
            "BLOCKED"
            if state.get("blocked")
            else "CACHED"
            if state.get("cache_hit")
            else out.get("status")
        )
        return {
            "answer": state["answer"],
            "status": status,
            "sources": state.get("sources", []),
            "rows": result.get("rows", []) if status not in ("BLOCKED", "CACHED") else [],
            "row_count": result.get("row_count", 0) if status not in ("BLOCKED", "CACHED") else 0,
            "sql": result.get("sql"),
            "redactions": state.get("redactions") or {},
            "alerts": state.get("alerts", []),
        }

    return ask


def copilot_from_env(
    search: Callable[[Caller, str, dict[str, str]], dict[str, Any]], conn: Any
) -> Callable[[Caller, Backend, str], dict[str, Any]] | None:  # pragma: no cover (needs a key)
    """Agent 4 behind query_data, only when a model key is configured (two LLMs in one request:
    the client's model calls the tool; Tessera's copilot model writes the SQL inside it).
    Unskippable gate (P13 §10): with a key, the copilot model does not start unless the latest
    copilot eval for the configured models, prompts and code passed (ai.eval_records). A refused
    copilot disables only the plain-English path; the read-only tools keep serving SQL."""
    if not any(os.environ.get(k) for k in ("GEMINI_API_KEY", "ANTHROPIC_API_KEY")):
        return None
    from tessera_agents.evals.records import assert_passing

    try:
        assert_passing(conn, ["copilot"])
    except SystemExit as refused:
        print(f"copilot gated off: {refused}", file=sys.stderr)  # stdout is the MCP stream
        return None

    from tessera_agents.cache.semantic import Context, SemanticCache
    from tessera_agents.evals.records import prompt_version, resolved_models
    from tessera_agents.graphs.copilot import GatewayCopilot, build
    from tessera_agents.guardrails import input_guard, output_guard
    from tessera_core.search.embed import FastEmbedder

    def run_copilot(caller: Caller, backend: Backend, question: str, alias: str) -> dict[str, Any]:
        out: dict[str, Any] = build(
            caller, backend, GatewayCopilot(alias), semantic.load(), search
        ).invoke({"question": question})
        return out

    cache: Any = None
    try:  # no Redis query engine -> no cache (the pipeline treats a missing cache as a miss)
        import redis

        embedder = FastEmbedder()
        cache = SemanticCache(
            redis.Redis.from_url(os.environ.get("TESSERA_REDIS_URL", "redis://localhost:6379/0")),
            embedder.query,
            Context(
                frozenset(),
                "default",
                tuple(resolved_models("copilot")),
                prompt_version("copilot"),
                embedder.name,
            ),
        )
        cache.ensure_index()
    except Exception:  # noqa: BLE001 (answer without a cache rather than not at all)
        cache = None
    import threading

    # Load the guard model now, not on the first user's question (a cold load outlasts the
    # guard's timeout, and a timed-out guard fails open).
    threading.Thread(target=input_guard.classify, args=("warm-up",), daemon=True).start()
    return guarded_ask(run_copilot, input_guard.classify, output_guard.scan, cache)


def _ops_dsn() -> str:
    from tessera_core import ops_db

    return ops_db.dsn()


def load_local_env(path: Path) -> None:
    """Local runs read .env explicitly. Clients such as Claude Code start this server with almost
    no environment; LiteLLM used to load .env as a side effect of being imported, which hid that,
    until the gateway switched the side effect off (LITELLM_MODE=PRODUCTION). Values already in
    the environment win, so a deployment's injected secrets are never overridden."""
    from dotenv import load_dotenv

    if path.exists():
        load_dotenv(path, override=False)


def main() -> None:  # pragma: no cover (process entry point)
    import psycopg
    from mcp.server.auth.middleware.auth_context import get_access_token

    from tessera_core import entitlements
    from tessera_core.queries.backend import IcebergBackend, TrinoBackend

    os.chdir(REPO)  # Settings reads .env from the working directory
    load_local_env(
        REPO / ".env"
    )  # the copilot's model key, Langfuse keys (before anything reads them)
    from tessera_core import telemetry

    telemetry.setup("tessera-mcp")
    conn = psycopg.connect(_ops_dsn(), autocommit=True)
    entitlements.seed(conn)
    trino = os.environ.get("TESSERA_MCP_BACKEND", "iceberg") == "trino"
    shared: Backend | None = None if trino else IcebergBackend()

    def backend_for(user: str) -> Backend:
        return TrinoBackend(user) if trino else shared  # type: ignore[return-value]

    limiter = RedisLimiter(os.environ.get("TESSERA_REDIS_URL", "redis://localhost:6379/0"))
    lineage = marquez_lineage(os.environ.get("TESSERA_MARQUEZ_URL", "http://localhost:5000"))
    if "--http" not in sys.argv:
        caller = entitlements.load(conn, os.environ.get("TESSERA_MCP_USER", "meera"))
        searcher = hybrid_search(conn)
        if not caller.grants:
            raise SystemExit(f"user {caller.sub} has no entitlements")
        build(
            caller,
            backend_for(caller.sub),
            limiter,
            PgAuditor(conn),
            lineage,
            search=searcher,
            copilot=copilot_from_env(searcher, conn),
        ).run("stdio")
        return

    issuer = os.environ.get("TESSERA_OIDC_ISSUER", "http://localhost:8180/realms/tessera")
    url = os.environ.get("TESSERA_MCP_URL", "http://localhost:8000/mcp")

    def identity() -> tuple[Caller, Backend, frozenset[str] | None]:
        token = get_access_token()  # set by the SDK's bearer middleware after KeycloakVerifier
        if token is None or token.claims is None:
            raise NotEntitledError("no authenticated user")
        user = token.claims["preferred_username"]  # the key in security.user_roles and in Trino
        return entitlements.load(conn, user), backend_for(user), frozenset(token.scopes)

    auth = AuthSettings(
        issuer_url=issuer,
        resource_server_url=url,
        required_scopes=["read:data"],
        validate_token_resource=False,
    )
    server = build(
        None,
        None,
        limiter,
        PgAuditor(conn),
        lineage,
        "http",
        identity,
        (KeycloakVerifier(issuer), auth),
        hybrid_search(conn),
        copilot_from_env(hybrid_search(conn), conn),
    )
    server.run(
        "streamable-http", host="127.0.0.1", port=8000, stateless_http=True, json_response=True
    )


if __name__ == "__main__":  # pragma: no cover
    main()

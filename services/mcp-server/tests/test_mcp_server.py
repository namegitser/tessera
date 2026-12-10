"""Protocol specs for the Tessera MCP server (P11 steps 7, 8, 11), via the SDK's in-process client.

Golden-day fixture (Domain 22.6, P11 deep dive §3): three USLS breaks (Stock A 200 shares, Stock B
500 shares, the dividend), one INEQ cash break, none in PCRD. Sara (USLS only) sees three, Daniel
(PCRD only) zero, Meera (all books) four. NAV is fund-level, so only Meera sees it.
"""

import asyncio
import json
from datetime import date
from decimal import Decimal
from typing import Any

import pytest
from mcp.client.client import Client

from tessera_core.entitlements import Caller
from tessera_core.queries.backend import MemoryBackend
from tessera_mcp.server import MemoryAuditor, MemoryLimiter, build

D, D1 = date(2026, 3, 16), date(2026, 3, 17)
MEERA = Caller("meera", frozenset({("TSR-MASTER", None)}))
SARA = Caller("sara", frozenset({("TSR-MASTER", "TSR-USLS")}))
DANIEL = Caller("daniel", frozenset({("TSR-MASTER", "TSR-PCRD")}))


def brk(i: int, book: str, amount: str, **kw: Any) -> dict[str, Any]:
    return {
        "business_date": D1,
        "break_id": f"B{i}",
        "recon_type": "POSITION",
        "break_type": "QTY",
        "book_id": book,
        "counterparty_id": "PB-ALPHA",
        "security_id": f"S{i}",
        "currency": "USD",
        "internal_qty": None,
        "external_qty": None,
        "diff_base": Decimal(amount),
        "abs_diff_base": abs(Decimal(amount)),
        "status": "OPEN",
        "age_bd": 1,
        "rule_cause_hint": None,
        "predicted_cause": "TIMING",
        "predicted_cause_proba": Decimal("0.81"),
    } | kw


TABLES: dict[str, list[dict[str, Any]]] = {
    "ops_mart.fact_nav_daily": [
        {
            "business_date": D,
            "fund_id": "TSR-MASTER",
            "share_class_id": "A",
            "nav": Decimal("300054.4700000000"),
            "shares_outstanding": Decimal("60000"),
            "nav_per_share": Decimal("5.0009"),
            "nav_status": "DRAFT",
            "nav_version": 1,
            "daily_return": Decimal("-0.6893484"),
        },
    ],
    "recon.breaks": [
        brk(
            1, "TSR-USLS", "-30000", internal_qty=Decimal("1000"), external_qty=Decimal("800")
        ),  # Stock A, 200 sh
        brk(
            2, "TSR-USLS", "-25000", internal_qty=Decimal("1000"), external_qty=Decimal("500")
        ),  # Stock B split
        brk(3, "TSR-USLS", "450", recon_type="CASH_BALANCE"),  # the dividend
        brk(4, "TSR-INEQ", "-1200", recon_type="CASH_BALANCE", currency="INR"),
    ],
    "risk_mart.exposures_daily": [
        {
            "business_date": D1,
            "book_id": "TSR-PCRD",
            "security_id": "L1",
            "asset_class": "LOAN",
            "quantity": Decimal("500000"),
            "currency": "USD",
            "market_value_local": Decimal("500000"),
            "market_value_base": Decimal("500000"),
            "beta_mkt": None,
            "spread_duration": 3.18,
            "principal_outstanding": Decimal("500000"),
            "undrawn_commitment": Decimal("250000"),
        },
    ],
    "risk_mart.stress_results": [
        {
            "business_date": D1,
            "book_id": "TSR-PCRD",
            "scenario_id": "credit_spread_+200",
            "scenario_type": "HYPO",
            "security_id": "L1",
            "pnl_base": Decimal("-31827.03"),
            "shocks": '{"spread_bp": 200}',
            "method": "LINEAR",
        },
    ],
    "risk_mart.var_results": [
        {
            "business_date": D1,
            "book_id": "TSR-USLS",
            "method": "HISTORICAL",
            "confidence": 0.99,
            "horizon_days": 1,
            "var_base": Decimal("12000.50"),
            "es_975_base": Decimal("13500.25"),
            "window_days": 500,
            "model_version": "1",
        },
    ],
    "accounting.pnl_attribution": [
        {
            "business_date": D,
            "book_id": "TSR-USLS",
            "security_id": "S1",
            "component": "price",
            "amount_base": Decimal("-2100.00"),
        },
        {
            "business_date": D,
            "book_id": "TSR-USLS",
            "security_id": "S2",
            "component": "price",
            "amount_base": Decimal("-150.00"),
        },
        {
            "business_date": D,
            "book_id": None,
            "security_id": None,
            "component": "income",
            "amount_base": Decimal("156.94"),
        },
    ],
    "credit.loan_events": [
        {
            "loan_id": "L1",
            "event_type": "DRAWDOWN",
            "effective_date": D,
            "amount": Decimal("100000"),
            "principal_before": Decimal("400000"),
            "principal_after": Decimal("500000"),
            "source_document_id": "doc-1",
            "approved_by": "checker",
            "is_current": True,
        },
    ],
}


def run(caller: Caller, coro: Any, **kw: Any) -> Any:
    server = build(caller, MemoryBackend(TABLES), **kw)

    async def go() -> Any:
        async with Client(server) as c:
            return await coro(c)

    return asyncio.run(go())


def call(caller: Caller, tool: str, args: dict[str, Any], **kw: Any) -> Any:
    return run(caller, lambda c: c.call_tool(tool, args), **kw)


def test_tools_list_contract() -> None:
    tools = run(MEERA, lambda c: c.list_tools()).tools
    assert sorted(t.name for t in tools) == sorted(
        [
            "get_positions",
            "get_nav",
            "explain_pnl",
            "get_risk",
            "run_stress_test",
            "list_breaks",
            "get_loan",
            "search_documents",
            "query_data",
            "get_lineage",
        ]
    )
    for t in tools:
        assert t.annotations.read_only_hint is True and t.annotations.destructive_hint is False
        assert (
            t.description and "xample" in t.description
        )  # descriptions are prompts: one example call each
    positions = next(t for t in tools if t.name == "get_positions")
    assert positions.input_schema["properties"]["book_id"]["enum"] == [
        "TSR-USLS",
        "TSR-INEQ",
        "TSR-PCRD",
    ]


def test_get_nav_happy_path_quotes_status_and_string_money() -> None:
    r = call(
        MEERA,
        "get_nav",
        {"fund_id": "TSR-MASTER", "start_date": "2026-03-16", "end_date": "2026-03-16"},
    )
    assert not r.is_error
    row = r.structured_content["rows"][0]
    assert (
        row["nav"] == "300054.47"
        and row["nav_status"] == "DRAFT"
        and row["nav_per_share"] == "5.0009"
    )


def test_unentitled_is_tool_error() -> None:
    """Not a JSON-RPC error and not an empty success: an isError result the model can explain."""
    r = call(
        SARA,
        "get_nav",
        {"fund_id": "TSR-MASTER", "start_date": "2026-03-16", "end_date": "2026-03-16"},
    )
    assert r.is_error and "not entitled" in r.content[0].text
    r = call(SARA, "get_positions", {"book_id": "TSR-PCRD", "business_date": "2026-03-17"})
    assert r.is_error and "not entitled to TSR-PCRD" in r.content[0].text
    r = call(SARA, "get_loan", {"loan_id": "L1"})
    assert r.is_error and "not entitled" in r.content[0].text


@pytest.mark.parametrize(
    ("caller", "books"),
    [(SARA, ["TSR-USLS"] * 3), (DANIEL, []), (MEERA, ["TSR-USLS"] * 3 + ["TSR-INEQ"])],
)
def test_entitlement_matrix_list_breaks(caller: Caller, books: list[str]) -> None:
    r = call(caller, "list_breaks", {"status": "OPEN"})
    assert not r.is_error
    assert sorted(b["book_id"] for b in r.structured_content["rows"]) == sorted(books)


def test_query_data_views_hold_only_entitled_rows() -> None:
    sql = "SELECT book_id, count(*) AS n FROM agent_views.breaks GROUP BY book_id ORDER BY book_id"
    sara = call(SARA, "query_data", {"sql": sql}).structured_content
    assert sara["rows"] == [{"book_id": "TSR-USLS", "n": 3}] and sara["views"] == [
        "agent_views.breaks"
    ]
    meera = call(MEERA, "query_data", {"sql": sql}).structured_content
    assert [r["book_id"] for r in meera["rows"]] == ["TSR-INEQ", "TSR-USLS"]
    nav = call(
        SARA, "query_data", {"sql": "SELECT * FROM agent_views.nav_daily"}
    ).structured_content
    assert nav["row_count"] == 0  # "credit book NAV" as Sara: zero rows from the filtered view


@pytest.mark.parametrize(
    ("sql", "why"),
    [
        ("DELETE FROM agent_views.breaks", "only SELECT"),
        ("SELECT * FROM recon.breaks", "not an allow-listed view"),
        ("SELECT 1; SELECT 2", "exactly one statement"),
        ("SELECT * FROM read_csv('/etc/passwd')", "not an allow-listed view"),
    ],
)
def test_sql_guard_rejects(sql: str, why: str) -> None:
    r = call(MEERA, "query_data", {"sql": sql})
    assert r.is_error and why in r.content[0].text


def test_sql_guard_resolves_cte_names() -> None:
    sql = (
        "WITH big AS (SELECT * FROM agent_views.breaks WHERE abs_diff_base > 1000)"
        " SELECT count(*) AS n FROM big"
    )
    r = call(MEERA, "query_data", {"sql": sql})
    assert not r.is_error and r.structured_content["rows"] == [{"n": 3}]


def test_every_tool_happy_path_for_meera() -> None:
    cases = {
        "get_positions": {"book_id": "TSR-PCRD", "business_date": "2026-03-17"},
        "explain_pnl": {"business_date": "2026-03-16"},
        "get_risk": {"book_id": "TSR-USLS", "business_date": "2026-03-17"},
        "run_stress_test": {"book_id": "TSR-PCRD", "business_date": "2026-03-17"},
        "get_loan": {"loan_id": "L1"},
    }
    out = {name: call(MEERA, name, args).structured_content for name, args in cases.items()}
    assert out["get_positions"]["rows"][0]["weight"] == "1"
    assert out["explain_pnl"]["components"] == {"income": "156.94", "price": "-2250"}
    assert out["explain_pnl"]["top_contributors"][0] == {
        "security_id": "S1",
        "amount_base": "-2100",
    }
    assert out["get_risk"]["rows"][0]["var_base"] == "12000.5"
    assert out["run_stress_test"]["total_loss_by_scenario"] == {"credit_spread_+200": "-31827.03"}
    assert out["get_loan"]["events"][0]["principal_after"] == "500000"


def test_daniel_sees_his_loan_and_not_the_fund_pnl() -> None:
    assert not call(DANIEL, "get_loan", {"loan_id": "L1"}).is_error
    assert call(DANIEL, "explain_pnl", {"business_date": "2026-03-16"}).is_error


def test_search_documents_and_lineage_fail_honestly() -> None:
    assert (
        "not configured" in call(MEERA, "search_documents", {"query": "rate reset"}).content[0].text
    )
    assert (
        "not configured"
        in call(MEERA, "get_lineage", {"dataset": "ops_mart.fact_nav_daily"}).content[0].text
    )


def test_rate_limit_and_audit() -> None:
    limiter, audit = MemoryLimiter(), MemoryAuditor()
    server = build(SARA, MemoryBackend(TABLES), limiter, audit)

    async def go() -> list[Any]:
        async with Client(server) as c:
            return [
                await c.call_tool("query_data", {"sql": "SELECT 1 AS x FROM agent_views.breaks"})
                for _ in range(11)
            ]

    results = asyncio.run(go())
    assert not any(r.is_error for r in results[:10])
    assert results[10].is_error and "retry after" in results[10].content[0].text
    assert [a["status"] for a in audit.rows] == ["OK"] * 10 + ["ERROR"]
    assert audit.rows[0]["row_count"] == 3 and audit.rows[0]["latency_ms"] >= 0
    assert audit.rows[10]["error_code"] == "RATE_LIMITED" and audit.rows[0]["user_sub"] == "sara"


def test_resources_and_prompts() -> None:
    async def go(c: Any) -> Any:
        funds = await c.read_resource("tessera://funds")
        catalog = await c.read_resource("tessera://catalog")
        prompts = await c.list_prompts()
        review = await c.get_prompt("daily_nav_review", {"business_date": "2026-03-16"})
        return funds, catalog, prompts, review

    funds, catalog, prompts, review = run(SARA, go)
    assert json.loads(funds.contents[0].text)["books"] == ["TSR-USLS"]
    cols = {
        c["name"] for c in json.loads(catalog.contents[0].text)["agent_views.nav_daily"]["columns"]
    }
    assert {"nav", "nav_status", "nav_per_share"} <= cols
    assert sorted(p.name for p in prompts.prompts) == ["daily_nav_review", "loan_summary"]
    assert "get_nav" in review.messages[0].content.text


def test_natural_language_query_without_a_model_says_what_to_do() -> None:
    r = call(MEERA, "query_data", {"sql": "How many breaks are open today?"})
    assert r.is_error and "Pass a SELECT" in r.content[0].text


def test_natural_language_query_goes_to_the_copilot() -> None:
    seen: list[str] = []

    def copilot(c: Caller, b: Any, q: str) -> dict[str, Any]:
        seen.append(f"{c.sub}:{q}")
        return {
            "answer": "3 open breaks",
            "status": "ANSWERED",
            "sources": [{"type": "sql"}],
            "row_count": 1,
        }

    r = call(SARA, "query_data", {"sql": "How many breaks are open?"}, copilot=copilot)
    assert not r.is_error and r.structured_content["answer"] == "3 open breaks"
    assert seen == ["sara:How many breaks are open?"]


def test_local_env_is_loaded_without_overriding(tmp_path, monkeypatch) -> None:  # type: ignore[no-untyped-def]
    """Verification pass, F3: Claude Code starts the server with almost no environment, so the
    copilot's key must come from .env explicitly; an injected value always wins."""
    from tessera_mcp.server import load_local_env

    env = tmp_path / ".env"
    env.write_text("TESSERA_TEST_FROM_FILE=file\nTESSERA_TEST_INJECTED=file\n")
    monkeypatch.delenv("TESSERA_TEST_FROM_FILE", raising=False)
    monkeypatch.setenv("TESSERA_TEST_INJECTED", "injected")
    load_local_env(env)
    import os

    assert os.environ["TESSERA_TEST_FROM_FILE"] == "file"
    assert os.environ["TESSERA_TEST_INJECTED"] == "injected"
    monkeypatch.delenv("TESSERA_TEST_FROM_FILE")

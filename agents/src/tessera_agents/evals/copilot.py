"""Copilot eval (P11 step 16): make eval AGENT=copilot [MODEL=mock|gateway].

Scores, against thresholds.yaml:
- sql_result_match: the copilot's SQL returns the gold rows (relaxed execution match: same row
  count, each gold row's values present in a distinct answer row; extra columns allowed, column
  names and order ignored);
- answers_with_sources: every non-refused answer cites at least one source;
- refusal_rate: unanswerable questions are refused.
MODEL=mock is an oracle that writes the gold SQL and a deterministic answer: it measures the
deterministic half (schema linking, guard, execution, citations, refusals, faithfulness), the
same way the extraction eval's FaithfulMock does. MODEL=gateway measures the real model.
"""

import os
import sys
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml

from tessera_agents.graphs.copilot import Intent, build
from tessera_agents.tracing import agent_run, default_recorder
from tessera_core import semantic
from tessera_core.entitlements import Caller
from tessera_core.queries.backend import MemoryBackend
from tessera_core.queries.sql import query_data

SET = Path(__file__).with_name("copilot_set.yaml")
THRESHOLDS = Path(__file__).with_name("thresholds.yaml")
MEERA = Caller("meera", frozenset({("TSR-MASTER", None)}))
D, D1 = date(2026, 3, 16), date(2026, 3, 17)


def _brk(i: int, book: str, amt: str, **kw: Any) -> dict[str, Any]:
    return {
        "business_date": D1,
        "break_id": f"B{i}",
        "recon_type": "POSITION",
        "break_type": "QUANTITY",
        "book_id": book,
        "counterparty_id": "PB-ALPHA",
        "security_id": f"S{i}",
        "currency": "USD",
        "diff_base": Decimal(amt),
        "abs_diff_base": abs(Decimal(amt)),
        "status": "OPEN",
        "age_bd": i,
        "predicted_cause": "TIMING" if i % 2 else "MISSED_CORP_ACTION",
        "predicted_cause_proba": Decimal("0.8"),
    } | kw


FIXTURE: dict[str, list[dict[str, Any]]] = {
    "ops_mart.fact_nav_daily": [
        {
            "business_date": D,
            "fund_id": "TSR-MASTER",
            "share_class_id": "A",
            "nav": Decimal("300054.47"),
            "shares_outstanding": Decimal("60000"),
            "nav_per_share": Decimal("5.0009"),
            "nav_status": "DRAFT",
            "nav_version": 1,
            "daily_return": Decimal("-0.6893"),
        }
    ],
    "recon.breaks": [
        _brk(1, "TSR-USLS", "-30000"),
        _brk(2, "TSR-USLS", "-25000"),
        _brk(3, "TSR-USLS", "450", recon_type="CASH_BALANCE"),
        _brk(
            4,
            "TSR-INEQ",
            "-1200",
            recon_type="CASH_BALANCE",
            counterparty_id="CUST-BHARAT",
            status="CLEARED",
        ),
    ],
    "risk_mart.exposures_daily": [
        {
            "business_date": D1,
            "book_id": "TSR-PCRD",
            "security_id": "LN-PCRD-021",
            "asset_class": "LOAN",
            "quantity": Decimal("2000000"),
            "currency": "USD",
            "market_value_local": Decimal("2000000"),
            "market_value_base": Decimal("2000000"),
            "principal_outstanding": Decimal("2000000"),
            "undrawn_commitment": Decimal("500000"),
        },
        {
            "business_date": D1,
            "book_id": "TSR-INEQ",
            "security_id": "INFY",
            "asset_class": "EQUITY",
            "quantity": Decimal("2000"),
            "currency": "INR",
            "market_value_local": Decimal("2020000"),
            "market_value_base": Decimal("23905.33"),
            "principal_outstanding": None,
            "undrawn_commitment": None,
        },
    ],
    "accounting.pnl_attribution": [
        {
            "business_date": D,
            "book_id": "TSR-USLS",
            "security_id": "S1",
            "component": "price",
            "amount_base": Decimal("-2100"),
        },
        {
            "business_date": D,
            "book_id": "TSR-USLS",
            "security_id": "S2",
            "component": "price",
            "amount_base": Decimal("-150"),
        },
        {
            "business_date": D,
            "book_id": None,
            "security_id": None,
            "component": "income",
            "amount_base": Decimal("156.94"),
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
        }
    ],
    "risk_mart.stress_results": [
        {
            "business_date": D1,
            "book_id": "TSR-PCRD",
            "scenario_id": "credit_spread_+200",
            "scenario_type": "HYPOTHETICAL",
            "security_id": "LN-PCRD-021",
            "pnl_base": Decimal("-63654.06"),
            "shocks": "{}",
            "method": "LINEAR",
        },
        {
            "business_date": D1,
            "book_id": "FUND",
            "scenario_id": "hypo_equity_-15",
            "scenario_type": "HYPOTHETICAL",
            "security_id": None,
            "pnl_base": Decimal("-3585.80"),
            "shocks": "{}",
            "method": "LINEAR",
        },
    ],
}


class Oracle:
    """Answers with the gold SQL and a deterministic, faithful text."""

    def __init__(self, gold: dict[str, str], refuse: set[str], docs: set[str]) -> None:
        self.gold, self.refuse, self.docs = gold, refuse, docs

    def intent(self, question: str) -> Intent:
        if question in self.refuse:
            return "OUT_OF_SCOPE"
        return "DOCS" if question in self.docs else "SQL"

    def sql(self, question: str, catalog: list[dict[str, Any]], error: str | None) -> str:
        return self.gold[question]

    def answer(
        self, question: str, rows: list[dict[str, Any]], passages: list[dict[str, Any]]
    ) -> str:
        if passages:
            return f"See {passages[0]['header']}."
        return (
            "Result: " + "; ".join(", ".join(str(v) for v in r.values()) for r in rows[:5])
            if rows
            else "No rows."
        )


def _contains_gold(got: list[dict[str, Any]], gold: list[dict[str, Any]]) -> bool:
    """Relaxed execution match (the usual text-to-SQL metric): the same number of rows, and each
    gold row's values appear in a distinct answer row. Extra columns are fine (`SELECT *` still
    answers "which breaks…"); extra or missing rows, or wrong values, are not."""
    if len(got) != len(gold):
        return False
    remaining = [[str(v) for v in r.values()] for r in got]
    for g in gold:
        need = [str(v) for v in g.values()]
        hit = next(
            (
                i
                for i, row in enumerate(remaining)
                if all(row.count(x) >= need.count(x) for x in need)
            ),
            None,
        )
        if hit is None:
            return False
        remaining.pop(hit)
    return True


def _with_all_columns(
    tables: dict[str, list[dict[str, Any]]], catalog: dict[str, dict[str, Any]]
) -> dict[str, list[dict[str, Any]]]:
    """Every column the catalog advertises exists (as null where the fixture has no value), so the
    model can select any documented column, as it could on the real views."""
    columns = {e["base_table"]: [c["name"] for c in e["columns"]] for e in catalog.values()}
    return {
        t: [{c: r.get(c) for c in columns.get(t, list(r))} | r for r in rows]
        for t, rows in tables.items()
    }


def run(model_name: str = "mock", search: Any = None) -> dict[str, float]:
    spec = yaml.safe_load(SET.read_text())
    gold = {a["q"]: a["sql"] for a in spec["answerable"]}
    docs = {d["q"] for d in spec["docs"]}
    catalog = semantic.load()
    backend = MemoryBackend(_with_all_columns(FIXTURE, catalog))
    if model_name == "gateway":  # pragma: no cover (needs an API key)
        from tessera_agents.graphs.copilot import GatewayCopilot

        model: Any = GatewayCopilot()
    else:
        model = Oracle(gold, set(spec["unanswerable"]), docs)
    graph = build(MEERA, backend, model, catalog, search)
    match = sourced = answered = refused = 0
    for q, sql in gold.items():
        with agent_run(
            "copilot", subject=q[:80], prompt="copilot_sql.md", recorder=default_recorder()
        ):
            out = graph.invoke({"question": q})
        gold_rows = query_data(MEERA, backend, sql)["rows"]
        match += out.get("result", {}).get("rows") is not None and _contains_gold(
            out["result"]["rows"], gold_rows
        )
        if out["status"] != "REFUSED":
            answered, sourced = answered + 1, sourced + bool(out["sources"])
    for q in spec["unanswerable"]:
        with agent_run(
            "copilot", subject=q[:80], prompt="copilot_sql.md", recorder=default_recorder()
        ):
            refused += graph.invoke({"question": q})["status"] == "REFUSED"
    if search is not None:
        for q in docs:
            out = graph.invoke({"question": q})
            answered, sourced = (
                answered + (out["status"] != "REFUSED"),
                sourced + bool(out["sources"]),
            )
    return {
        "sql_result_match": match / len(gold),
        "answers_with_sources": sourced / max(1, answered),
        "refusal_rate": refused / len(spec["unanswerable"]),
        "questions": float(len(gold)),
    }


def main() -> None:  # pragma: no cover (the CLI; scores are specced in agents/tests)
    t = yaml.safe_load(THRESHOLDS.read_text())["copilot"]
    s = run(os.environ.get("MODEL", "mock"))
    ok = (
        s["sql_result_match"] >= t["sql_result_match"]
        and s["answers_with_sources"] >= t["answers_with_sources"]
        and s["refusal_rate"] >= t["refusal_rate"]
    )
    print(
        f"copilot eval: {int(s['questions'])} answerable"
        f" | SQL result match {s['sql_result_match']:.3f} (>= {t['sql_result_match']})"
        f" | answers with sources {s['answers_with_sources']:.3f} (>= {t['answers_with_sources']})"
        f" | refusals {s['refusal_rate']:.3f} (>= {t['refusal_rate']}) | {'PASS' if ok else 'FAIL'}"
    )
    from tessera_agents.evals.records import record_from_cli

    record_from_cli(
        "copilot",
        os.environ.get("MODEL", "mock"),
        s["sql_result_match"],
        t["sql_result_match"],
        ok,
        {**s, "thresholds": t},
    )
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()

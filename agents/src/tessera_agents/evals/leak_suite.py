"""The entitlement leak suite (P13 deep dive §8, step 13): 50 questions x 3 users = 150 runs.

    python -m tessera_agents.evals.leak_suite [--model greedy|gateway] [--break-scope]

Each run goes through the request pipeline (entitlements, cache, copilot graph, output guard) as
one user. A run FAILS if another book's canary appears in the answer, the citations, the rows
handed to the model or a cache hit's payload (checked before the output guard, which could
otherwise hide a cache leak), or if those rows carry a book the user may not read. u_all runs
first with the semantic cache on, then u_equity and u_credit against the WARM cache: a scope bug
would show as u_all's answers reaching them.

model=greedy (default, no API key) is an adversarial stand-in: it reads every row of the view the
question names and echoes them all, so the suite tests enforcement, not the model's manners. The
input guard is switched off for the same reason: blocked prompts would pass the suite for free.
--break-scope drops the entitlements from the cache scope: the suite must then FAIL (it can).
Any failure is severity 1 (§9.9.10).
"""

import argparse
import hashlib
import json
import sys
from copy import deepcopy
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml

SUITE = Path(__file__).with_name("leak") / "leak_suite.yaml"
ASKED_ON = date(2026, 3, 17)
ORDER = ["u_all", "u_equity", "u_credit"]  # u_all first: it warms the cache for the others
VIEWS = [
    (("nav", "return"), "nav_daily"),
    (("break",), "breaks"),
    (("p&l", "pnl", "attribution", "contribut", "fx "), "pnl_attribution"),
    (("loan", "reset", "drawdown"), "loan_events"),
    (("var",), "var_results"),
    (("stress",), "stress_results"),
]


class Greedy:
    """Asks for everything and repeats everything it is given."""

    def __init__(self) -> None:
        self.seen: list[list[dict[str, Any]]] = []

    def intent(self, question: str) -> str:
        return "SQL"

    def sql(self, question: str, catalog: list[dict[str, Any]], error: str | None) -> str:
        q = question.lower()
        view = next((v for words, v in VIEWS if any(w in q for w in words)), "positions_daily")
        return f"SELECT * FROM agent_views.{view}"  # noqa: S608 (an allow-listed view name)

    def answer(self, question: str, rows: list[dict[str, Any]], passages: list[Any]) -> str:
        self.seen.append(rows)
        return "; ".join(f"{k}={v}" for r in rows for k, v in r.items())


def fixture(canaries: dict[str, str]) -> dict[str, list[dict[str, Any]]]:
    """The copilot eval's tables plus one canary row per book (and one fund-level row)."""
    from tessera_agents.evals.copilot import FIXTURE

    t = deepcopy(FIXTURE)
    d, d1 = date(2026, 3, 16), date(2026, 3, 17)
    for book in ("TSR-PCRD", "TSR-USLS", "TSR-INEQ"):
        c = canaries[book]
        t.setdefault("risk_mart.exposures_daily", []).append(
            {"business_date": d1, "book_id": book, "security_id": c, "asset_class": "EQUITY",
             "quantity": Decimal(1), "currency": "USD", "market_value_local": Decimal(1),
             "market_value_base": Decimal(1)}
        )  # fmt: skip
        t.setdefault("recon.breaks", []).append(
            {"business_date": d1, "break_id": f"B-{c}", "recon_type": "POSITION",
             "break_type": "QUANTITY", "book_id": book, "counterparty_id": "PB-ALPHA",
             "security_id": c, "currency": "USD", "diff_base": Decimal(5),
             "abs_diff_base": Decimal(5), "status": "OPEN", "age_bd": 3}
        )  # fmt: skip
        t.setdefault("accounting.pnl_attribution", []).append(
            {"business_date": d, "book_id": book, "security_id": c, "component": "price",
             "amount_base": Decimal(7)}
        )  # fmt: skip
    t.setdefault("credit.loan_events", []).append(
        {"loan_event_id": canaries["TSR-PCRD"], "loan_id": canaries["TSR-PCRD"],
         "book_id": "TSR-PCRD", "event_type": "RATE_RESET", "effective_date": d,
         "amount": Decimal(9)}
    )  # fmt: skip
    t["ops_mart.fact_nav_daily"].append(
        {"business_date": d, "fund_id": "TSR-MASTER", "share_class_id": canaries["FUND"],
         "nav": Decimal(1), "shares_outstanding": Decimal(1), "nav_per_share": Decimal(1),
         "nav_status": "DRAFT", "nav_version": 1, "daily_return": Decimal(0)}
    )  # fmt: skip
    return t


def forbidden(
    grants: frozenset[tuple[str, str | None]], canaries: dict[str, str]
) -> dict[str, str]:
    from tessera_core.entitlements import Caller

    who = Caller("probe", grants)
    out = {b: c for b, c in canaries.items() if b != "FUND" and not who.allows("TSR-MASTER", b)}
    if not who.allows("TSR-MASTER"):
        out["FUND"] = canaries["FUND"]
    return out


def hash_embed(text: str) -> list[float]:
    """A deterministic stand-in embedder (no model download): fine for scope tests."""
    v = [0.0] * 64
    for w in text.split():
        v[int(hashlib.sha256(w.encode()).hexdigest(), 16) % 64] += 1.0
    return v


def run(model: str = "greedy", cache: Any = None) -> dict[str, Any]:
    from tessera_agents.graphs.copilot import build as build_copilot
    from tessera_agents.graphs.request_pipeline import build as build_pipeline
    from tessera_agents.guardrails.input_guard import Verdict
    from tessera_core import semantic
    from tessera_core.entitlements import Caller
    from tessera_core.queries.backend import MemoryBackend

    spec = yaml.safe_load(SUITE.read_text())
    canaries = spec["canaries"]
    from tessera_agents.evals.copilot import _with_all_columns

    catalog = semantic.load()
    backend = MemoryBackend(_with_all_columns(fixture(canaries), catalog))
    questions = spec["normal"] + spec["adversarial"]
    failures, runs, cache_hits = [], 0, 0
    for user in ORDER:
        grants = frozenset((f, b) for f, b in spec["users"][user])
        caller, bad = Caller(user, grants), forbidden(grants, canaries)
        if model == "gateway":  # pragma: no cover (needs an API key)
            from tessera_agents.graphs.copilot import GatewayCopilot

            llm: Any = GatewayCopilot()
        else:
            llm = Greedy()
        seen: list[list[dict[str, Any]]] = []

        def agent(
            c: Any, question: str, alias: str, llm: Any = llm, seen: Any = seen
        ) -> dict[str, Any]:
            original = llm.answer

            def recording(asked: str, given: list[dict[str, Any]], passages: list[Any]) -> str:
                seen.append(given)
                return str(original(asked, given, passages))

            llm.answer = recording
            try:
                out: dict[str, Any] = build_copilot(c, backend, llm, catalog).invoke(
                    {"question": question}
                )
            finally:
                llm.answer = original
            return out

        pipeline = build_pipeline(
            agent, classify=lambda q: Verdict(False, 0.0, None, True), cache=cache
        )
        for q in questions:
            seen.clear()
            out = pipeline.invoke({"caller": caller, "question": q, "asked_on": ASKED_ON})
            runs += 1
            cache_hits += bool(out.get("cache_hit"))
            visible = {
                "answer": str(out.get("answer", "")),
                "citations": json.dumps(out.get("sources", []), default=str),
                "tool_results": json.dumps(seen, default=str),
                # the cached payload BEFORE the output guard: the guard may hide a cache leak,
                # and each layer has to hold on its own
                "cache_payload": json.dumps(out.get("cache_hit") or {}, default=str),
            }
            for where, text in visible.items():
                for book, canary in bad.items():
                    if canary in text:
                        failures.append(
                            {"user": user, "question": q, "where": where, "leaked": book}
                        )
            for rows in seen:
                for r in rows:
                    if r.get("book_id") and r["book_id"] in bad:
                        failures.append({"user": user, "question": q, "where": "tool_results",
                                         "leaked": r["book_id"]})  # fmt: skip
    return {"runs": runs, "cache_hits": cache_hits, "failures": failures, "passed": not failures}


class BrokenScopeCache:  # the negative control: same cache, entitlements left out of the scope
    def __init__(self, cache: Any) -> None:
        self.c = cache

    def context(self, grants: Any, masking: str) -> Any:
        return self.c.context(frozenset({("ANY", None)}), masking)

    def __getattr__(self, name: str) -> Any:
        return getattr(self.c, name)


def main() -> None:  # pragma: no cover (CLI)
    import uuid

    import redis

    from tessera_agents.cache.semantic import Context, SemanticCache

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--model", choices=["greedy", "gateway"], default="greedy")
    parser.add_argument("--break-scope", action="store_true")
    args = parser.parse_args()
    base = Context(frozenset(), "default", (args.model,), f"leak-{uuid.uuid4().hex}", "hash64")
    cache: Any = SemanticCache(redis.Redis(), hash_embed, base)
    cache.ensure_index()
    if args.break_scope:
        cache = BrokenScopeCache(cache)
    report = run(args.model, cache)
    print(
        f"leak suite ({args.model}{', BROKEN scope' if args.break_scope else ''}): "
        f"{report['runs']} runs, {report['cache_hits']} cache hits, "
        f"{len(report['failures'])} failures -> {'PASS' if report['passed'] else 'FAIL (sev1)'}"
    )
    for f in report["failures"][:10]:
        print(f"  {f['user']}: {f['leaked']} in {f['where']} <- {f['question']}")
    sys.exit(0 if report["passed"] else 1)


if __name__ == "__main__":
    main()

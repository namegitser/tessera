"""P13 S2 step 11: the router's arithmetic, the acceptance rule, and escalation in the pipeline."""

from typing import Any

from tessera_agents.evals.router_acceptance import accept, mcnemar_exact
from tessera_agents.router import LARGE, SMALL, Router


def test_logistic_routing() -> None:
    r = Router(
        lambda q: [1.0, 0.0] if "why" in q else [0.0, 1.0], {"coef": [2.0, -1.0], "intercept": -1.2}
    )
    assert (
        round(r.p_complex("why did NAV fall"), 3) == 0.690
    )  # sigmoid(0.8), the phase doc's example
    assert r.route("why did NAV fall") == LARGE and r.route("NAV yesterday") == SMALL


def test_acceptance_is_paired_and_strict() -> None:
    assert mcnemar_exact(1, 0) == 1.0 and round(mcnemar_exact(0, 8), 4) == 0.0078
    lost_one = accept([True] * 26, [True] * 25 + [False], 26.0, 10.6)
    assert lost_one["delta_points"] == 3.85 and not lost_one["accepted"]  # the measured result
    same = accept([True, False], [True, False], 2.0, 1.0)
    assert same["accepted"] and same["cost_ratio"] == 0.5
    pricier = accept([True], [True], 1.0, 1.2)
    assert not pricier["accepted"]


def test_pipeline_escalates_a_failed_small_answer() -> None:
    from tessera_agents.graphs.copilot import self_check_failed
    from tessera_agents.graphs.request_pipeline import build
    from tessera_agents.guardrails.input_guard import Verdict
    from tessera_agents.guardrails.output_guard import Scanned
    from tessera_core.entitlements import Caller

    calls: list[str] = []

    def agent(caller: Caller, question: str, alias: str) -> dict[str, Any]:
        calls.append(alias)
        if alias == SMALL:
            return {"status": "WITHHELD", "answer": "withheld", "sources": [{"type": "sql"}]}
        return {"status": "ANSWERED", "answer": "NAV 1.0", "sources": [{"type": "sql"}]}

    class Small:
        def route(self, q: str) -> str:
            return SMALL

    graph = build(
        agent,
        classify=lambda q: Verdict(False, 0.0, None, True),
        scan=lambda text, caller: Scanned(text),
        router=Small(),
        self_check_failed=self_check_failed,
    )
    out = graph.invoke({"caller": Caller("u", frozenset({("F", None)})), "question": "NAV?"})
    assert calls == [SMALL, LARGE] and out["escalated"] and out["answer"] == "NAV 1.0"
    unrouted = build(
        agent, classify=lambda q: Verdict(False, 0.0, None, True), scan=lambda t, c: Scanned(t)
    )
    calls.clear()
    unrouted.invoke({"caller": Caller("u", frozenset({("F", None)})), "question": "NAV?"})
    assert calls == [LARGE]  # no accepted router: everything goes to the large model

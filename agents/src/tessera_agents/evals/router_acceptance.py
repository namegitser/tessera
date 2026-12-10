"""Router acceptance (P13 deep dive §6, step 11): routed vs all-large, PAIRED on the same questions.

    TESSERA_RECORD_RUNS=1 python -m tessera_agents.evals.router_acceptance

Accepted only if accuracy drops by less than 1 point while cost falls (§9.9.5). On 26 questions
one question is 3.85 points, so the rule means "no question lost": the report counts the flips
(right -> wrong, wrong -> right) and gives McNemar's exact p, as for champion-challenger (P09).
Cost is relative per call (small 0.10, large 1.00, the phase doc's illustration) because the
local cost map has no Gemini 3 prices; token totals are printed beside it.
"""

import sys
from collections import Counter
from math import comb
from typing import Any

import yaml

COST = {"tessera-small": 0.10, "tessera-large": 1.00}


def mcnemar_exact(b: int, c: int) -> float:
    """Two-sided exact binomial test on the discordant pairs b (right->wrong), c (wrong->right)."""
    n = b + c
    if n == 0:
        return 1.0
    tail = sum(comb(n, k) for k in range(min(b, c) + 1)) / 2**n
    return float(min(1.0, 2 * tail))


def accept(
    large_ok: list[bool], routed_ok: list[bool], cost_large: float, cost_routed: float
) -> dict[str, Any]:
    n = len(large_ok)
    worse = sum(a and not b for a, b in zip(large_ok, routed_ok, strict=True))
    better = sum(b and not a for a, b in zip(large_ok, routed_ok, strict=True))
    delta = (sum(large_ok) - sum(routed_ok)) / n * 100
    return {
        "questions": n,
        "accuracy_large": sum(large_ok) / n,
        "accuracy_routed": sum(routed_ok) / n,
        "delta_points": round(delta, 2),
        "right_to_wrong": worse,
        "wrong_to_right": better,
        "mcnemar_p": round(mcnemar_exact(worse, better), 4),
        "cost_ratio": round(cost_routed / cost_large, 4) if cost_large else None,
        "accepted": delta < 1 and cost_routed < cost_large,
    }


def main() -> None:  # pragma: no cover (real model calls through the gateway)
    from tessera_agents.evals.copilot import FIXTURE, MEERA, SET, _contains_gold, _with_all_columns
    from tessera_agents.graphs.copilot import GatewayCopilot, build, self_check_failed
    from tessera_agents.router import LARGE, SMALL, Router
    from tessera_core import semantic
    from tessera_core.queries.backend import MemoryBackend
    from tessera_core.queries.sql import query_data
    from tessera_core.search.embed import FastEmbedder

    calls: Counter[str] = Counter()

    class Counted(GatewayCopilot):
        def intent(self, question: str) -> Any:
            calls[SMALL] += 1
            return super().intent(question)

        def sql(self, *a: Any) -> str:
            calls[self.alias] += 1
            return super().sql(*a)

        def answer(self, *a: Any) -> str:
            calls[self.alias] += 1
            return super().answer(*a)

    spec = yaml.safe_load(SET.read_text())
    catalog = semantic.load()
    backend = MemoryBackend(_with_all_columns(FIXTURE, catalog))
    router = Router(FastEmbedder().query)

    def run(question: str, alias: str) -> dict[str, Any]:
        out: dict[str, Any] = build(MEERA, backend, Counted(alias), catalog).invoke(
            {"question": question}
        )
        return out

    large_ok, routed_ok, cost = [], [], {"large": 0.0, "routed": 0.0}
    routes, escalations = Counter[str](), 0
    for a in spec["answerable"]:
        gold = query_data(MEERA, backend, a["sql"])["rows"]

        def correct(out: dict[str, Any], gold: list[Any] = gold) -> bool:
            rows = out.get("result", {}).get("rows")
            return rows is not None and _contains_gold(rows, gold)

        calls.clear()
        large_ok.append(correct(run(a["q"], LARGE)))
        cost["large"] += sum(COST[k] * v for k, v in calls.items())
        calls.clear()
        alias = router.route(a["q"])
        routes[alias] += 1
        out = run(a["q"], alias)
        if alias == SMALL and self_check_failed(out):
            escalations += 1
            out = run(a["q"], LARGE)
        routed_ok.append(correct(out))
        cost["routed"] += sum(COST[k] * v for k, v in calls.items())
    report = accept(large_ok, routed_ok, cost["large"], cost["routed"])
    report |= {"routed_small": routes[SMALL], "escalations": escalations}
    print(yaml.safe_dump(report, sort_keys=False))
    sys.exit(0 if report["accepted"] else 1)


if __name__ == "__main__":
    main()

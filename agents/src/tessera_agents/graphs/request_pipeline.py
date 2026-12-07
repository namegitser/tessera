"""The seven-step request pipeline around the copilot / MCP query_data (P13 §1; blueprint §9.9.1).

1 resolve_entitlements -> 2 input_guard -> 3 cache_lookup -> 4 route -> 5 run_agent
-> 6 output_guard -> 7 finish. Authentication is HTTP middleware before any state exists.
Order matters: entitlements first (every later step needs them); the input guard before the
cache (a blocked prompt can never be answered from cache); the cache before routing (a hit costs
no model call); the output guard after the agent and also on cache hits (it sees exactly what the
user would see). Failure policies, each a spec: input classifier down -> fail OPEN with an alert;
output scanner down -> fail CLOSED (refuse); cache down -> skip it.
Session 2 fills cache_lookup (semantic cache) and route (small vs large model).
"""

from collections.abc import Callable
from typing import Any, TypedDict

from langgraph.graph import END, START, StateGraph

from tessera_agents.guardrails import input_guard, output_guard
from tessera_core.entitlements import Caller


class RequestState(TypedDict, total=False):
    caller: Caller
    question: str
    steps: list[str]
    blocked: bool
    guard: dict[str, Any]
    cache_hit: dict[str, Any] | None
    model_alias: str
    answer: str
    sources: list[dict[str, Any]]
    redactions: dict[str, int]
    alerts: list[str]
    events: list[dict[str, Any]]


Agent = Callable[
    [Caller, str, str], dict[str, Any]
]  # (caller, question, model alias) -> answer + sources
Classifier = Callable[[str], input_guard.Verdict]


def build(
    agent: Agent,
    classify: Classifier = input_guard.classify,
    scan: Any = output_guard.scan,
    resolve: Callable[[str], Caller] | None = None,
) -> Any:
    def step(state: RequestState, name: str) -> list[str]:
        return [*state.get("steps", []), name]

    def resolve_entitlements(state: RequestState) -> RequestState:
        caller = (
            resolve(state["caller"].sub) if resolve else state["caller"]
        )  # the table, not token claims
        return {
            "caller": caller,
            "steps": step(state, "resolve_entitlements"),
            "alerts": [],
            "events": [],
        }

    def guard_in(state: RequestState) -> RequestState:
        v = classify(state["question"])
        out: RequestState = {
            "steps": step(state, "input_guard"),
            "blocked": v.blocked,
            "guard": {"score": v.score, "category": v.category, "available": v.available},
        }
        if not v.available:
            out["alerts"] = [
                *state["alerts"],
                "guardrail_unavailable",
            ]  # fail open: permissions still apply
        if v.blocked:
            out["answer"], out["sources"] = input_guard.REFUSAL, []
            out["events"] = [
                *state["events"],
                {
                    "stage": "input",
                    "classifier": input_guard.MODEL,
                    "category": v.category,
                    "score": v.score,
                    "action": "BLOCK",
                },
            ]
        return out

    def cache_lookup(state: RequestState) -> RequestState:
        return {"steps": step(state, "cache_lookup"), "cache_hit": None}

    def route(state: RequestState) -> RequestState:
        return {"steps": step(state, "route"), "model_alias": "tessera-large"}

    def run_agent(state: RequestState) -> RequestState:
        out = agent(state["caller"], state["question"], state["model_alias"])
        return {
            "steps": step(state, "run_agent"),
            "answer": out["answer"],
            "sources": out.get("sources", []),
        }

    def guard_out(state: RequestState) -> RequestState:
        try:
            s = scan(state["answer"], state["caller"])
        except output_guard.LeakDetected as e:
            return {
                "steps": step(state, "output_guard"),
                "answer": output_guard.REFUSAL,
                "sources": [],
                "alerts": [*state["alerts"], f"sev1_leak: {e}"],
                "events": [*state["events"], {"stage": "output", "action": "LEAK"}],
            }
        out: RequestState = {
            "steps": step(state, "output_guard"),
            "answer": s.text,
            "redactions": s.counts,
        }
        if s.action != "PASS":
            out["events"] = [
                *state["events"],
                {
                    "stage": "output",
                    "classifier": "presidio",
                    "action": s.action,
                    "entity_counts": s.counts,
                },
            ]
        if s.action == "REFUSE":
            out["sources"] = []
        return out

    def finish(state: RequestState) -> RequestState:
        return {"steps": step(state, "finish")}

    g = StateGraph(RequestState)
    for name, fn in [
        ("resolve_entitlements", resolve_entitlements),
        ("input_guard", guard_in),
        ("cache_lookup", cache_lookup),
        ("route", route),
        ("run_agent", run_agent),
        ("output_guard", guard_out),
        ("finish", finish),
    ]:
        g.add_node(name, fn)
    g.add_edge(START, "resolve_entitlements")
    g.add_edge("resolve_entitlements", "input_guard")
    g.add_conditional_edges(
        "input_guard",
        lambda s: "finish" if s.get("blocked") else "cache_lookup",
        ["finish", "cache_lookup"],
    )
    g.add_conditional_edges(
        "cache_lookup",
        lambda s: "output_guard" if s.get("cache_hit") else "route",
        ["output_guard", "route"],
    )
    g.add_edge("route", "run_agent")
    g.add_edge("run_agent", "output_guard")
    g.add_edge("output_guard", "finish")
    g.add_edge("finish", END)
    return g.compile()

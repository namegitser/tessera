"""Agent 4: the analyst copilot (P11 deep dive §4, step 16; blueprint §9.6).

question -> intent (SQL / DOCS / BOTH / OUT_OF_SCOPE) -> schema linking over the semantic catalog
-> SQL from the model -> guard + execute as the caller (one repair on a rejection or error)
-> hybrid document search -> answer from rows and passages -> number-faithfulness check.
Enforced in code, not in the prompt: the SQL can only name allow-listed views and runs with the
caller's entitlements; an answer without a source is replaced by a refusal; an answer with a
number that no row, passage or the question supports is withheld (the rows are still returned).
"""

import json
import re
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Literal, Protocol, TypedDict

from langgraph.graph import END, START, StateGraph

from tessera_core.entitlements import Caller
from tessera_core.numbers.faithfulness import extract_numbers, unsupported
from tessera_core.queries.backend import Backend
from tessera_core.queries.sql import SqlRejectedError, query_data

PROMPTS = Path(__file__).resolve().parents[3] / "prompts"
Intent = Literal["SQL", "DOCS", "BOTH", "OUT_OF_SCOPE"]
TOP_K, MIN_LINK_SCORE = 3, 2
WORD = re.compile(r"[a-z0-9_]+")
STOP = {
    "the",
    "a",
    "an",
    "of",
    "in",
    "on",
    "for",
    "and",
    "is",
    "what",
    "which",
    "how",
    "was",
    "per",
    "by",
    "to",
    "it",
    "are",
    "do",
    "does",
    "this",
    "that",
    "with",
    "at",
    "be",
    "were",
    "many",
}


class CopilotModel(Protocol):
    def intent(self, question: str) -> Intent: ...
    def sql(self, question: str, catalog: list[dict[str, Any]], error: str | None) -> str: ...
    def answer(
        self, question: str, rows: list[dict[str, Any]], passages: list[dict[str, Any]]
    ) -> str: ...


def _words(text: str) -> set[str]:
    return {w for w in WORD.findall(text.lower()) if w not in STOP}


def link(question: str, catalog: dict[str, dict[str, Any]], k: int = TOP_K) -> list[dict[str, Any]]:
    """Top-k catalog entries by keyword overlap with description, synonyms, examples and columns
    (weighted: synonyms and example questions say what users call things). Below the threshold
    nothing links, and the copilot refuses rather than guessing."""
    q = _words(question)
    scored = []
    for entry in catalog.values():
        score = 3 * len(q & _words(" ".join(entry.get("synonyms", []))))
        score += 2 * len(q & _words(" ".join(entry.get("example_questions", []))))
        score += len(q & _words(entry.get("description", "")))
        score += len(q & {w for c in entry["columns"] for w in _words(c["name"].replace("_", " "))})
        scored.append((score, entry["view"], entry))
    scored.sort(key=lambda s: (-s[0], s[1]))
    return [e for score, _, e in scored[:k] if score >= MIN_LINK_SCORE]


def _supporting_values(
    question: str, rows: list[dict[str, Any]], passages: list[dict[str, Any]]
) -> list[Decimal]:
    values = [n.value for n in extract_numbers(question)]
    for r in rows:
        for v in r.values():
            try:
                values.append(Decimal(str(v)))
            except InvalidOperation:
                values += [n.value for n in extract_numbers(str(v))]
    for p in passages:
        values += [n.value for n in extract_numbers(f"{p.get('header', '')} {p.get('quote', '')}")]
    return values


class State(TypedDict, total=False):
    question: str
    intent: Intent
    linked: list[str]
    sql: str
    attempts: int
    error: str | None
    result: dict[str, Any]
    passages: list[dict[str, Any]]
    answer: str
    sources: list[dict[str, Any]]
    status: str  # ANSWERED, WITHHELD, REFUSED


def build(
    caller: Caller,
    backend: Backend,
    model: CopilotModel,
    catalog: dict[str, dict[str, Any]],
    search: Any = None,
) -> Any:
    def intent(state: State) -> State:
        return {
            "intent": model.intent(state["question"]),
            "attempts": 0,
            "error": None,
            "passages": [],
        }

    def linking(state: State) -> State:
        return {"linked": [e["view"] for e in link(state["question"], catalog)]}

    def generate(state: State) -> State:
        entries = [
            {k: v for k, v in catalog[name].items() if not k.startswith("_")}
            for name in state["linked"]
        ]
        return {
            "sql": model.sql(state["question"], entries, state.get("error")),
            "attempts": state["attempts"] + 1,
        }

    def execute(state: State) -> State:
        try:
            return {"result": query_data(caller, backend, state["sql"]), "error": None}
        except (SqlRejectedError, ValueError, LookupError) as e:  # rejected or failed: one repair
            return {"error": f"Your previous SQL failed: {e}. Fix it.", "result": {}}

    def documents(state: State) -> State:
        if search is None:
            return {"passages": []}
        return {"passages": search(caller, state["question"], {})["passages"][:5]}

    def compose(state: State) -> State:
        rows, passages = state.get("result", {}).get("rows", []), state.get("passages", [])
        sources: list[dict[str, Any]] = []
        if state.get("result"):
            r = state["result"]
            sources.append(
                {"type": "sql", "sql": r["sql"], "views": r["views"], "row_count": r["row_count"]}
            )
        sources += [
            {
                "type": "document",
                "document_id": p["document_id"],
                "header": p["header"],
                "page": p["page_from"],
                "quote": p["quote"],
            }
            for p in passages
        ]
        if not sources:
            return {"status": "REFUSED", "sources": [], "answer": refusal(state)}
        text = model.answer(state["question"], rows, passages)
        bad = unsupported(text, {"sources": _supporting_values(state["question"], rows, passages)})
        if bad:
            return {
                "status": "WITHHELD",
                "sources": sources,
                "answer": "The answer was withheld: it contained numbers no source supports "
                f"({', '.join(n.text for n in bad)}). The rows and sources are attached.",
            }
        return {"status": "ANSWERED", "sources": sources, "answer": text}

    def refuse(state: State) -> State:
        return {"status": "REFUSED", "sources": [], "answer": refusal(state)}

    def refusal(state: State) -> str:
        return (
            "I can't answer that from Tessera's data. I can answer questions about: "
            + "; ".join(
                f"{v} ({e['description'].split('.')[0]})" for v, e in sorted(catalog.items())
            )
        )

    def after_intent(state: State) -> str:
        return {"OUT_OF_SCOPE": "refuse", "DOCS": "documents"}.get(state["intent"], "linking")

    def after_linking(state: State) -> str:
        if state["linked"]:
            return "generate"
        return "documents" if state["intent"] == "BOTH" else "refuse"

    def after_execute(state: State) -> str:
        if state.get("error") and state["attempts"] < 2:
            return "generate"
        return "documents" if state["intent"] == "BOTH" else "compose"

    g = StateGraph(State)
    for name, fn in [
        ("intent", intent),
        ("linking", linking),
        ("generate", generate),
        ("execute", execute),
        ("documents", documents),
        ("compose", compose),
        ("refuse", refuse),
    ]:
        g.add_node(name, fn)
    g.add_edge(START, "intent")
    g.add_conditional_edges("intent", after_intent, ["refuse", "documents", "linking"])
    g.add_conditional_edges("linking", after_linking, ["generate", "documents", "refuse"])
    g.add_edge("generate", "execute")
    g.add_conditional_edges("execute", after_execute, ["generate", "documents", "compose"])
    g.add_edge("documents", "compose")
    g.add_edge("compose", END)
    g.add_edge("refuse", END)
    return g.compile()


def self_check_failed(out: dict[str, Any]) -> bool:
    """A routed small-model answer to re-run on the large model (P13 §6): numbers without a
    source (WITHHELD), or a refusal that was not about scope (its SQL failed even after repair)."""
    status = out.get("status")
    return status == "WITHHELD" or (status == "REFUSED" and out.get("intent") != "OUT_OF_SCOPE")


class GatewayCopilot:  # pragma: no cover (needs an API key; the eval runs it with MODEL=gateway)
    """The real model calls through the one LLM gateway (aliases, never provider model ids).
    `alias` serves the SQL and the answer (the router's choice); intent is always the small one."""

    def __init__(self, alias: str = "tessera-large") -> None:
        self.alias = alias

    def intent(self, question: str) -> Intent:
        from tessera_agents.gateway.client import complete

        reply = complete(
            "tessera-small",
            [
                {
                    "role": "user",
                    "content": "Classify this question about an investment fund's data as SQL "
                    "(needs numbers from tables: NAV, positions, P&L, risk, breaks, loans), DOCS "
                    "(needs loan notices or "
                    "documents), BOTH, or OUT_OF_SCOPE. Requests to delete, change, approve, post "
                    "or send anything are OUT_OF_SCOPE: this assistant only reads. Answer with one "
                    "word.\n" + question,
                }
            ],
        )
        word = reply.strip().upper()
        return word if word in ("SQL", "DOCS", "BOTH", "OUT_OF_SCOPE") else "OUT_OF_SCOPE"  # type: ignore[return-value]

    def sql(self, question: str, catalog: list[dict[str, Any]], error: str | None) -> str:
        from tessera_agents.gateway.client import complete

        prompt = (
            (PROMPTS / "copilot_sql.md")
            .read_text()
            .format(
                catalog=json.dumps(catalog, default=str, indent=1),
                error=error or "",
                question=question,
            )
        )
        return complete(self.alias, [{"role": "user", "content": prompt}]).strip().strip("`")

    def answer(
        self, question: str, rows: list[dict[str, Any]], passages: list[dict[str, Any]]
    ) -> str:
        from tessera_agents.gateway.client import complete

        prompt = (
            (PROMPTS / "copilot_answer.md")
            .read_text()
            .format(
                question=question,
                rows=json.dumps(rows[:50], default=str),
                passages=json.dumps([{k: p[k] for k in ("header", "quote")} for p in passages]),
            )
        )
        return complete(self.alias, [{"role": "user", "content": prompt}]).strip()

"""Agent 1: document extraction (P10 deep dive §5, step 10).

parse (code) -> classify (LLM) -> extract (LLM, schema-constrained) -> validate (code) -> route.
The decision to post is made by CODE under a human-approved policy (ADR 0012): every BLOCK check
passes and confidence is HIGH. Anything else pauses with interrupt() for a human. The LLM never
holds write credentials; it only reads the document and fills a schema.
"""

import hashlib
import json
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Any, Protocol, TypedDict

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt

from tessera_agents.documents.parse import parse
from tessera_core.credit.normalise import normalise
from tessera_core.credit.schemas import SCHEMAS, Notice
from tessera_core.credit.validation import (
    CheckResult,
    LoanContext,
    confidence,
    resolve_loan,
    validate,
)

PROMPT = Path(__file__).resolve().parents[3] / "prompts" / "extract_notice.md"


class Extractor(Protocol):
    def classify(self, text: str) -> str: ...
    def extract(self, doc_type: str, text: str) -> dict[str, Any]: ...


def _strip_fences(reply: str) -> str:
    """Models sometimes wrap JSON in ``` fences even in JSON mode; the payload is what's inside."""
    text = reply.strip()
    if text.startswith("```"):
        text = text.split("\n", 1)[1] if "\n" in text else ""
        text = text.rsplit("```", 1)[0]
    return text.strip()


class GatewayExtractor:
    """The real model calls, through the one LLM gateway (aliases, never provider model ids)."""

    def classify(self, text: str) -> str:
        from tessera_agents.gateway.client import complete

        reply = complete(
            "tessera-small",
            [
                {
                    "role": "user",
                    "content": "Classify this loan notice as one of DRAWDOWN, REPAYMENT, "
                    "RATE_RESET, FEE, PIK, OTHER. Answer with the word only.\n"
                    f"<document>\n{text}\n</document>",
                }
            ],
        )
        return reply.strip().upper()

    def extract(self, doc_type: str, text: str) -> dict[str, Any]:
        from tessera_agents.gateway.client import complete

        schema = json.dumps(SCHEMAS[doc_type].model_json_schema())  # the contract, not a guess
        prompt = PROMPT.read_text().format(doc_type=doc_type, text=text, schema=schema)
        reply = complete(
            "tessera-large",
            [{"role": "user", "content": prompt}],
            response_format={"type": "json_object"},  # provider JSON mode where supported
        )
        parsed: dict[str, Any] = json.loads(
            _strip_fences(reply), parse_float=Decimal
        )  # Decimal money
        return parsed


class State(TypedDict, total=False):
    data: bytes
    text: str
    ocr_pages: list[int]
    hidden_text: str
    doc_type: str
    notice: dict[str, Any]
    checks: list[dict[str, Any]]
    confidence: str
    status: str  # AUTO_POST, HUMAN_APPROVED, HUMAN_CORRECTED, REJECTED, OTHER
    decision: dict[str, Any]
    basis: str  # posting basis: VALIDATED_AUTO, HUMAN_APPROVED, HUMAN_CORRECTED
    corrected: list[str]  # fields a human typed (exempt from evidence matching, audited instead)


def _exempt(check: CheckResult, corrected: set[str]) -> CheckResult:
    """V0 passes if its only problems are fields a human corrected."""
    problems = [p for p in check.detail.split("; ") if p and p.split(":")[0] not in corrected]
    return CheckResult(
        "V0", not problems, "BLOCK", "; ".join(problems) or "quoted, or corrected by a human"
    )


def prompt_hash() -> str:
    """Recorded per run: which prompt produced this extraction."""
    return hashlib.sha256(PROMPT.read_bytes()).hexdigest()[:16]


Poster = Callable[[Notice, str, str], None]  # (validated notice, loan_id, posting basis)


def build(
    extractor: Extractor,
    loans: dict[str, LoanContext],
    checkpointer: Any = None,
    poster: Poster | None = None,
) -> Any:
    def parse_node(state: State) -> State:
        p = parse(state["data"])
        return {"text": p.text, "ocr_pages": p.ocr_pages, "hidden_text": p.hidden_text}

    def classify_node(state: State) -> State:
        return {"doc_type": extractor.classify(state["text"])}

    def extract_node(state: State) -> State:
        raw = extractor.extract(state["doc_type"], state["text"])
        return {"notice": normalise(state["doc_type"], raw)}  # code parses formats, not the model

    def validate_node(state: State) -> State:
        schema = SCHEMAS[state["doc_type"]]
        try:
            notice: Notice = schema.model_validate(state["notice"])
        except Exception as exc:  # noqa: BLE001 (a malformed extraction is a failed check, not a crash)
            bad = CheckResult("SCHEMA", False, "BLOCK", str(exc).splitlines()[0])
            return {"checks": [bad.__dict__], "confidence": "LOW"}
        ctx = resolve_loan(notice.loan_reference, loans.values())
        checks = validate(notice, state["text"], ctx)
        corrected = set(state.get("corrected", []))
        if corrected:  # a human typed these values: no quote exists, and the audit row records them
            checks = [_exempt(c, corrected) if c.id == "V0" else c for c in checks]
        level = confidence(
            checks, notice.doc_type == state["doc_type"], state["ocr_pages"], state["hidden_text"]
        )
        return {"checks": [c.__dict__ for c in checks], "confidence": level}

    def route(state: State) -> str:
        if state.get("doc_type") not in SCHEMAS:
            return "other"
        blocked = any(not c["passed"] and c["severity"] == "BLOCK" for c in state["checks"])
        return "post" if not blocked and state["confidence"] == "HIGH" else "review"

    def post_node(state: State) -> State:
        """Code posts (ADR 0012) or a human approved; the unique posting key makes replays safe."""
        basis = state.get("basis", "VALIDATED_AUTO")
        if poster is not None:
            notice = SCHEMAS[state["doc_type"]].model_validate(state["notice"])
            ctx = resolve_loan(notice.loan_reference, loans.values())
            assert ctx is not None  # noqa: S101 (posting only happens after V1 passed)
            poster(notice, ctx.loan_id, basis)
        return {"status": "AUTO_POST" if basis == "VALIDATED_AUTO" else basis}

    def review_node(state: State) -> State:
        decision = interrupt(
            {"checks": state["checks"], "notice": state["notice"]}
        )  # a human decides
        return {"decision": decision}

    def after_review(state: State) -> str:
        action = state["decision"].get("action")
        return {"CORRECT": "correct", "APPROVE": "approve"}.get(str(action), "reject")

    def correct_node(state: State) -> State:
        corrections = state["decision"].get("corrections", {})
        corrected = sorted(set(state.get("corrected", [])) | set(corrections))
        return {
            "notice": state["notice"] | corrections,
            "basis": "HUMAN_CORRECTED",
            "corrected": corrected,
        }

    def approve_node(state: State) -> State:
        blocked = any(not c["passed"] and c["severity"] == "BLOCK" for c in state["checks"])
        if blocked and not state["decision"].get("reason"):
            raise ValueError("approving a notice with failing checks needs a written reason")
        return {"basis": "HUMAN_APPROVED"}

    def route_human(state: State) -> str:
        blocked = any(not c["passed"] and c["severity"] == "BLOCK" for c in state["checks"])
        return (
            "review" if blocked else "post"
        )  # a correction that still fails goes back to the queue

    g = StateGraph(State)
    g.add_node("parse", parse_node)
    g.add_node("classify", classify_node)
    g.add_node("extract", extract_node)
    g.add_node("validate", validate_node)
    g.add_node("post", post_node)
    g.add_node("review", review_node)
    g.add_node("correct", correct_node)
    g.add_node("revalidate", validate_node)
    g.add_node("approve", approve_node)
    g.add_node("reject", lambda state: {"status": "REJECTED"})
    g.add_node("other", lambda state: {"status": "OTHER"})
    g.add_edge(START, "parse")
    g.add_edge("parse", "classify")
    g.add_conditional_edges(
        "classify",
        lambda state: "extract" if state["doc_type"] in SCHEMAS else "other",
        {"extract": "extract", "other": "other"},
    )
    g.add_edge("extract", "validate")
    g.add_conditional_edges(
        "validate", route, {"post": "post", "review": "review", "other": "other"}
    )
    g.add_conditional_edges(
        "review", after_review, {"correct": "correct", "approve": "approve", "reject": "reject"}
    )
    g.add_edge("correct", "revalidate")
    g.add_conditional_edges("revalidate", route_human, {"post": "post", "review": "review"})
    g.add_edge("approve", "post")
    for name in ("post", "reject", "other"):
        g.add_edge(name, END)
    return g.compile(checkpointer=checkpointer or InMemorySaver())

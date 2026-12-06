"""Agent 3: break investigation (P10 deep dive §7, steps 21–22).

hypotheses (break classifier top-2) -> evidence -> deterministic confirmation -> structured
proposal -> interrupt for a human -> execute through the engine API with an idempotency key.
Confirmations are recon's own proofs (spark_jobs.engines.recon.cause_hints: one owner): a cause
is only proposed when code proves it. The agent cannot "just fix it": the engine API is the only
writer and executes only an approved action, once per idempotency key.
"""

import hashlib
import json
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Annotated, Any, Literal, Protocol, TypedDict

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt
from pydantic import BaseModel, Field

from spark_jobs.engines.recon.cause_hints import (
    SplitAction,
    UnsettledTrade,
    split_hint,
    timing_hint,
)

SPLIT_WINDOW_BD = 3


class MarkTiming(BaseModel):
    action: Literal["MARK_TIMING"] = "MARK_TIMING"
    expected_clear_date: date


class RaiseWithCounterparty(BaseModel):
    action: Literal["RAISE_WITH_COUNTERPARTY"] = "RAISE_WITH_COUNTERPARTY"
    counterparty_id: str
    cause: str
    draft_email: str


class ApplyCorpAction(BaseModel):
    action: Literal["APPLY_CORP_ACTION"] = "APPLY_CORP_ACTION"
    corp_action_id: str
    book_id: str


class Escalate(BaseModel):
    action: Literal["ESCALATE"] = "ESCALATE"
    reason: str


Action = Annotated[
    MarkTiming | RaiseWithCounterparty | ApplyCorpAction | Escalate, Field(discriminator="action")
]


class Proposal(BaseModel):
    break_id: str
    cause: str
    proposal: Action
    evidence: dict[str, Any]


@dataclass(frozen=True)
class Break:
    break_id: str
    business_date: date
    counterparty_id: str
    book_id: str
    security_id: str
    our_qty: Decimal
    their_qty: Decimal


class Hypotheses(Protocol):
    def top2(self, b: Break) -> list[str]: ...  # the break classifier (model server or fact_break)


class Evidence(Protocol):
    def unsettled_trades(self, b: Break) -> list[UnsettledTrade]: ...
    def splits(self, b: Break) -> list[SplitAction]: ...


class EngineAPI(Protocol):
    def execute(
        self, proposal: dict[str, Any], idempotency_key: str, approver: str
    ) -> dict[str, Any]: ...


class State(TypedDict, total=False):
    brk: dict[str, Any]
    hypotheses: list[str]
    proposal: dict[str, Any]
    decision: dict[str, Any]
    result: dict[str, Any]
    status: str


def confirm(cause: str, b: Break, ev: Evidence) -> tuple[Any, dict[str, Any]] | None:
    """Code proves a cause or it is not proposed."""
    if cause == "TIMING":
        hit = timing_hint(b.our_qty - b.their_qty, ev.unsettled_trades(b), b.business_date)
        if hit:
            clear = max(date.fromisoformat(d) for d in hit[1]["settle_dates"])
            return MarkTiming(expected_clear_date=clear), hit[1]
    if cause == "MISSED_CORP_ACTION":
        hit = split_hint(b.our_qty, b.their_qty, ev.splits(b), b.business_date, SPLIT_WINDOW_BD)
        if hit and hit[1]["missed_by"] == "COUNTERPARTY":
            email = (
                f"Please apply corporate action {hit[1]['action_id']} (ex {hit[1]['ex_date']}) to "
                f"{b.security_id}: our quantity {b.our_qty} vs your {b.their_qty}"
                f" (ratio {hit[1]['ratio']})."
            )
            return RaiseWithCounterparty(
                counterparty_id=b.counterparty_id, cause=cause, draft_email=email
            ), hit[1]
        if hit:
            return ApplyCorpAction(corp_action_id=hit[1]["action_id"], book_id=b.book_id), hit[1]
    return None


def idempotency_key(thread_id: str, proposal: dict[str, Any]) -> str:
    return hashlib.sha256(
        (thread_id + json.dumps(proposal, sort_keys=True, default=str)).encode()
    ).hexdigest()


def build(
    hypotheses: Hypotheses, evidence: Evidence, engine: EngineAPI, checkpointer: Any = None
) -> Any:
    def brk(state: State) -> Break:
        d = state["brk"]
        return Break(
            d["break_id"],
            date.fromisoformat(str(d["business_date"])),
            d["counterparty_id"],
            d["book_id"],
            d["security_id"],
            Decimal(str(d["our_qty"])),
            Decimal(str(d["their_qty"])),
        )

    def hypothesize(state: State) -> State:
        return {"hypotheses": hypotheses.top2(brk(state))}

    def investigate(state: State) -> State:
        b = brk(state)
        for cause in state["hypotheses"]:
            found = confirm(cause, b, evidence)
            if found:
                action, proof = found
                return {
                    "proposal": Proposal(
                        break_id=b.break_id, cause=cause, proposal=action, evidence=proof
                    ).model_dump(mode="json")
                }
        reason = f"neither {' nor '.join(state['hypotheses'])} could be confirmed in code"
        return {
            "proposal": Proposal(
                break_id=b.break_id, cause="UNKNOWN", proposal=Escalate(reason=reason), evidence={}
            ).model_dump(mode="json")
        }

    def approval(state: State) -> State:
        return {
            "decision": interrupt({"proposal": state["proposal"]})
        }  # PROPOSED_FIX: a human decides

    def execute(state: State, config: RunnableConfig) -> State:
        d = state["decision"]
        if d.get("action") != "APPROVE":
            return {"status": "REJECTED"}
        proposal = state["proposal"] | ({"proposal": d["edited"]} if d.get("edited") else {})
        key = idempotency_key(str(config.get("configurable", {})["thread_id"]), proposal)
        return {"result": engine.execute(proposal, key, d["approver"]), "status": "EXECUTED"}

    g = StateGraph(State)
    g.add_node("hypothesize", hypothesize)
    g.add_node("investigate", investigate)
    g.add_node("approval", approval)
    g.add_node("execute", execute)
    g.add_edge(START, "hypothesize")
    g.add_edge("hypothesize", "investigate")
    g.add_edge("investigate", "approval")
    g.add_edge("approval", "execute")
    g.add_edge("execute", END)
    return g.compile(checkpointer=checkpointer or InMemorySaver())

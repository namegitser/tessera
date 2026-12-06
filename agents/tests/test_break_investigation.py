"""Break agent (P10 steps 21–22; Domain 14.4–14.5 golden day): Stock B -> RAISE_WITH_COUNTERPARTY
(a 2-for-1 split the broker missed), Stock A -> MARK_TIMING (clears on the settle date), nothing
provable -> ESCALATE, and an approval executes exactly once even if the resume is replayed."""

from datetime import date
from decimal import Decimal
from typing import Any

from langgraph.types import Command

from spark_jobs.engines.recon.cause_hints import SplitAction, UnsettledTrade
from tessera_agents.graphs.break_investigation import Break, build

D = Decimal
DAY = date(2026, 3, 16)


class Model:
    def __init__(self, causes: list[str]) -> None:
        self.causes = causes

    def top2(self, b: Break) -> list[str]:
        return self.causes


class Facts:
    def unsettled_trades(self, b: Break) -> list[UnsettledTrade]:
        return (
            [UnsettledTrade("T-200", D(200), DAY, date(2026, 3, 17))]
            if b.security_id == "STOCK-A"
            else []
        )

    def splits(self, b: Break) -> list[SplitAction]:
        return [SplitAction("CA-B-2FOR1", D(2), D(1), DAY)] if b.security_id == "STOCK-B" else []


class Engine:
    """The engine API test double: stores each idempotency key once, like ops.break_actions."""

    def __init__(self) -> None:
        self.executed: dict[str, dict[str, Any]] = {}

    def execute(
        self, proposal: dict[str, Any], idempotency_key: str, approver: str
    ) -> dict[str, Any]:
        if idempotency_key not in self.executed:
            self.executed[idempotency_key] = {
                "action": proposal["proposal"]["action"],
                "approver": approver,
            }
        return self.executed[idempotency_key]


def brk(security: str, ours: int, theirs: int) -> dict[str, Any]:
    return {
        "break_id": f"BRK-{security}",
        "business_date": DAY,
        "counterparty_id": "PB-ALPHA",
        "book_id": "TSR-USLS",
        "security_id": security,
        "our_qty": D(ours),
        "their_qty": D(theirs),
    }


def run(
    security: str, ours: int, theirs: int, causes: list[str], engine: Engine | None = None
) -> tuple[Any, Any, dict]:  # type: ignore[type-arg]
    graph = build(Model(causes), Facts(), engine or Engine())
    config = {"configurable": {"thread_id": f"break:BRK-{security}"}}
    return graph, config, graph.invoke({"brk": brk(security, ours, theirs)}, config)


def test_stock_b_missed_split_is_raised_with_the_broker() -> None:
    _, _, state = run("STOCK-B", -1000, -500, ["MISSED_CORP_ACTION", "TIMING"])
    p = state["proposal"]
    assert (
        p["cause"] == "MISSED_CORP_ACTION" and p["proposal"]["action"] == "RAISE_WITH_COUNTERPARTY"
    )
    assert p["evidence"]["ratio"] == "2.000" and p["evidence"]["missed_by"] == "COUNTERPARTY"
    assert "__interrupt__" in state  # PROPOSED_FIX: nothing executes without a human


def test_stock_a_timing_clears_on_the_settle_date() -> None:
    _, _, state = run(
        "STOCK-A", 1200, 1000, ["MISSED_CORP_ACTION", "TIMING"]
    )  # hypothesis 1 is rejected
    assert state["proposal"]["proposal"] == {
        "action": "MARK_TIMING",
        "expected_clear_date": "2026-03-17",
    }


def test_nothing_provable_escalates() -> None:
    _, _, state = run("STOCK-C", 1000, 900, ["MISSED_CORP_ACTION", "TIMING"])
    assert state["proposal"]["proposal"]["action"] == "ESCALATE"


def test_approval_executes_exactly_once_even_if_replayed() -> None:
    engine = Engine()
    graph, config, _ = run("STOCK-B", -1000, -500, ["MISSED_CORP_ACTION", "TIMING"], engine)
    done = graph.invoke(Command(resume={"action": "APPROVE", "approver": "priya"}), config)
    assert done["status"] == "EXECUTED" and done["result"]["approver"] == "priya"
    graph2, config2, _ = run(
        "STOCK-B", -1000, -500, ["MISSED_CORP_ACTION", "TIMING"], engine
    )  # a replayed run
    graph2.invoke(Command(resume={"action": "APPROVE", "approver": "priya"}), config2)
    assert len(engine.executed) == 1  # same thread + same action -> same key -> one execution

"""P10 steps 21-22 live path: GoldBreakFacts reads recon's tables (Domain 14.4: Stock A timing,
Stock B split the broker missed), and the job pauses one thread per break, once."""

from datetime import date
from decimal import Decimal
from typing import Any

from langgraph.checkpoint.memory import InMemorySaver

from tessera_agents.break_investigation_job import run
from tessera_agents.tools.breaks import GoldBreakFacts
from tessera_core.queries.backend import MemoryBackend

D = Decimal
DAY = date(2026, 3, 16)


def brk(
    security: str, ours: str | None, theirs: str | None, kind: str = "QUANTITY", **kw: Any
) -> dict[str, Any]:
    return {
        "business_date": DAY,
        "break_id": f"BRK-{security}",
        "recon_type": "POSITION",
        "break_type": kind,
        "status": "OPEN",
        "counterparty_id": "PB-ALPHA",
        "book_id": "TSR-USLS",
        "security_id": security,
        "internal_qty": None if ours is None else D(ours),
        "external_qty": None if theirs is None else D(theirs),
        "rule_cause_hint": None,
        "predicted_cause": None,
    } | kw


def gold() -> MemoryBackend:
    return MemoryBackend(
        {
            "recon.breaks": [
                brk("STOCK-A", "1200", "1000"),  # 200 bought today, settles T+1
                brk("STOCK-B", "-1000", "-500", predicted_cause="MISSED_CORP_ACTION"),
                brk("STOCK-C", None, "300", "EXTERNAL_ONLY"),  # nothing explains it
                brk("STOCK-D", "5", "4", status="RESOLVED"),  # closed
                brk("CASH", "1", "2", recon_type="CASH_BALANCE"),  # not a position
            ],
            "ops_mart.fact_break": [
                {
                    "business_date": DAY,
                    "break_id": "BRK-STOCK-A",
                    "predicted_cause": "PRICE_SOURCE",
                    "predicted_cause_2": "TIMING",
                }
            ],
            "trading.trades": [
                {
                    "trade_id": "T-200",
                    "book_id": "TSR-USLS",
                    "security_id": "STOCK-A",
                    "signed_quantity": D(200),
                    "trade_date": DAY,
                    "settle_date": date(2026, 3, 17),
                    "status": "ACTIVE",
                    "is_current": True,
                },
                {
                    "trade_id": "T-OLD",
                    "book_id": "TSR-USLS",
                    "security_id": "STOCK-A",
                    "signed_quantity": D(999),
                    "trade_date": DAY,
                    "settle_date": date(2026, 3, 17),
                    "status": "ACTIVE",
                    "is_current": False,
                },
            ],
            "market.corporate_actions": [
                {
                    "ca_id": "CA-B-2FOR1",
                    "security_id": "STOCK-B",
                    "action_type": "SPLIT",
                    "ratio_num": D(2),
                    "ratio_den": D(1),
                    "ex_date": DAY,
                    "is_current": True,
                }
            ],
        }
    )


def test_open_position_breaks_with_a_missing_side_as_zero() -> None:
    breaks = GoldBreakFacts(gold()).open_breaks(DAY)
    assert [b["break_id"] for b in breaks] == ["BRK-STOCK-A", "BRK-STOCK-B", "BRK-STOCK-C"]
    assert breaks[2]["our_qty"] == "0"


def test_hypotheses_rank_and_evidence_is_current_knowledge() -> None:
    facts = GoldBreakFacts(gold())
    from tessera_agents.graphs.break_investigation import Break

    facts.open_breaks(DAY)
    a = Break("BRK-STOCK-A", DAY, "PB-ALPHA", "TSR-USLS", "STOCK-A", D(1200), D(1000))
    c = Break("BRK-STOCK-C", DAY, "PB-ALPHA", "TSR-USLS", "STOCK-C", D(0), D(300))
    assert facts.top2(a) == ["PRICE_SOURCE", "TIMING"]  # the classifier's order
    assert facts.top2(c) == ["TIMING", "MISSED_CORP_ACTION"]  # no hypothesis: the provable ones
    assert [t.trade_id for t in facts.unsettled_trades(a)] == ["T-200"]  # superseded row ignored


class Conn:
    def __init__(self) -> None:
        self.proposals: dict[str, tuple[Any, ...]] = {}

    def execute(self, sql: str, params: tuple[Any, ...]) -> "Conn":
        if sql.startswith("SELECT"):
            self._rows = [(k,) for k in params[0] if k in self.proposals]
        else:
            self.proposals.setdefault(params[0], params)
        return self

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._rows


def test_each_break_is_investigated_once_and_paused_for_a_human() -> None:
    conn, saver = Conn(), InMemorySaver()
    assert run(conn, GoldBreakFacts(gold()), DAY, saver) == {"proposed": 3, "already": 0}
    actions = {k: __import__("json").loads(v[4])["proposal"] for k, v in conn.proposals.items()}
    assert actions["BRK-STOCK-A"]["action"] == "MARK_TIMING"
    assert (
        actions["BRK-STOCK-B"]["action"] == "RAISE_WITH_COUNTERPARTY"
    )  # the broker missed the split
    assert actions["BRK-STOCK-C"]["action"] == "ESCALATE"
    assert conn.proposals["BRK-STOCK-A"][2] == "break:BRK-STOCK-A"
    assert run(conn, GoldBreakFacts(gold()), DAY, saver) == {"proposed": 0, "already": 3}

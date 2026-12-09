"""P10 step 19: the eod_close NAV review task over the lakehouse's own tables (GoldNavData),
saving the memo and opening the DRAFT sign-off row; a failure is recorded, never silent."""

from datetime import date
from decimal import Decimal
from typing import Any

import pytest

from tessera_agents.nav_review_job import run
from tessera_agents.tools.nav import GoldNavData
from tessera_agents.tracing import MemoryRecorder
from tessera_core.queries.backend import MemoryBackend

D = Decimal
DAY = date(2026, 3, 16)


def nav_row(cls: str, version: int, nav: str, flag: bool = False) -> dict[str, Any]:
    return {
        "business_date": DAY,
        "fund_id": "TSR-MASTER",
        "share_class_id": cls,
        "nav_version": version,
        "nav": D(nav),
        "nav_per_share": D("16.1658"),
        "daily_return": D("0.0042026"),
        "nav_status": "DRAFT",
        "tolerance_flag": flag,
        "attribution_residual": D("0.00"),
    }


def brk(book: str | None, status: str, bp: str | None, day: date = DAY) -> dict[str, Any]:
    return {
        "business_date": day,
        "break_id": f"{book}-{status}-{bp}",
        "book_id": book,
        "security_id": "B",
        "counterparty_id": "PB-ALPHA",
        "break_type": "QUANTITY",
        "diff_base": D("-1000.00"),
        "materiality_bp": None if bp is None else D(bp),
        "status": status,
        "predicted_cause": "MISSED_CORP_ACTION",
    }


GOLD = MemoryBackend(
    {
        "accounting.nav": [
            nav_row("A", 1, "900000.00"),
            nav_row("A", 2, "969156.38"),  # the restated version is the one reviewed
            nav_row("I", 2, "646243.27"),
        ],
        "accounting.pnl_attribution": [
            {
                "business_date": DAY,
                "book_id": "TSR-USLS",
                "security_id": "A",
                "component": "price",
                "amount_base": D("5000.00"),
            },
            {
                "business_date": DAY,
                "book_id": None,
                "security_id": None,
                "component": "fees",
                "amount_base": D("-20.00"),
            },
            {
                "business_date": DAY,
                "book_id": None,
                "security_id": None,
                "component": "RESIDUAL",
                "amount_base": D("0.00"),
            },
        ],
        "market.price_quality": [
            {
                "security_id": "C",
                "price_date": DAY,
                "quality_flag": "STALE",
                "rule_hits": "STALE",
                "is_current": True,
            },
            {
                "security_id": "A",
                "price_date": DAY,
                "quality_flag": "OK",
                "rule_hits": None,
                "is_current": True,
            },
        ],
        "market.price_overrides": [],
        "recon.breaks": [
            brk("TSR-USLS", "OPEN", "0.2"),  # small: neither material nor NAV-affecting
            brk("TSR-USLS", "PROPOSED_FIX", "6.0"),  # material -> notes
            brk("TSR-INEQ", "OPEN", "75"),  # >= 50 bp -> affects NAV -> HOLD
            brk("TSR-USLS", "RESOLVED", "90"),  # closed: not open
            brk("OTHER-FUND", "OPEN", "90"),  # another fund's book
            brk("TSR-USLS", "OPEN", "90", day=date(2026, 3, 17)),  # another day
        ],
    }
)
BOOKS = {"TSR-USLS", "TSR-INEQ", "TSR-PCRD"}


def test_gold_nav_reads_the_latest_version_and_the_engines_residual_rule() -> None:
    nav = GoldNavData(GOLD, BOOKS).nav("TSR-MASTER", "2026-03-16")
    assert nav["nav_version"] == 2 and [c["share_class_id"] for c in nav["classes"]] == ["A", "I"]
    assert nav["nav_total"] == D("1615399.65")
    assert nav["residual_threshold"] == D("100")  # max(USD 100, 0.1 bp x 1.6m = 16.15)
    assert nav["tolerance_ok"] is True
    with pytest.raises(LookupError):
        GoldNavData(GOLD, BOOKS).nav("TSR-MASTER", "2026-03-17")


def test_gold_attribution_exceptions_and_breaks() -> None:
    data = GoldNavData(GOLD, BOOKS)
    attribution = data.attribution("TSR-MASTER", "2026-03-16")
    assert {(a["security"], a["component"]) for a in attribution} == {
        ("A", "PRICE"),
        ("fund", "FEE"),
    }
    assert data.price_exceptions("2026-03-16") == [
        {"security_id": "C", "flag": "STALE", "rule_hits": "STALE"}
    ]
    breaks = {b["materiality_bp"]: b for b in data.open_breaks("TSR-MASTER", "2026-03-16")}
    assert set(breaks) == {D("0.2"), D("6.0"), D("75")}
    assert [breaks[D(x)]["material"] for x in ("0.2", "6.0", "75")] == [False, True, True]
    assert [breaks[D(x)]["affects_nav"] for x in ("0.2", "6.0", "75")] == [False, False, True]


class Conn:
    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    def execute(self, sql: str, params: tuple[Any, ...]) -> None:
        self.calls.append((sql, params))


class Writer:
    def __init__(self, body: str) -> None:
        self.body = body

    def write(self, tool_results: dict[str, Any], floor: str, avoid: list[str]) -> dict[str, str]:
        return {"recommendation": "SIGN_OFF", "body": self.body}


def test_run_saves_the_memo_and_opens_a_draft_signoff() -> None:
    conn, recorder = Conn(), MemoryRecorder()
    memo = run(
        conn,
        GoldNavData(GOLD, BOOKS),
        Writer("NAV per share 16.1658, version 2."),
        "TSR-MASTER",
        DAY,
        recorder,
    )
    assert (
        memo.floor == "HOLD" and memo.recommendation == "HOLD"
    )  # the 75 bp break; model said SIGN_OFF
    assert memo.faithfulness_ok  # 16.1658 and the int version 2 both come from get_nav
    (memo_sql, memo_args), (signoff_sql, signoff_args) = conn.calls
    assert "ops.nav_memos" in memo_sql and memo_args[:5] == (DAY, "TSR-MASTER", 2, "HOLD", "HOLD")
    assert (
        "WHERE ops.nav_signoffs.status = 'DRAFT'" in signoff_sql
    )  # a reviewed row is never touched
    assert signoff_args == (DAY, "TSR-MASTER", 2, "HOLD")
    assert recorder.rows[0]["status"] == "OK" and recorder.rows[0]["subject"] == "TSR-MASTER/v2"
    assert memo_args[-1] == recorder.rows[0]["run_id"]  # memo -> agent.runs -> Langfuse trace


def test_a_failing_model_is_recorded_and_nothing_is_saved() -> None:
    class Down:
        def write(self, *a: Any, **kw: Any) -> dict[str, str]:
            raise TimeoutError("gateway")

    conn, recorder = Conn(), MemoryRecorder()
    with pytest.raises(TimeoutError):
        run(conn, GoldNavData(GOLD, BOOKS), Down(), "TSR-MASTER", DAY, recorder)
    assert conn.calls == [] and recorder.rows[0]["status"] == "ERROR"

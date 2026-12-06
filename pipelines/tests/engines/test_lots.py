"""Spec for the HAND-BUILT tax-lot engine (decision #30; P03 step 3). Written by Claude, before the
owner implements spark_jobs/engines/core/lots.py.

Every spec is xfail(strict=True) while `roll_forward` raises NotImplementedError: CI stays green.
When the owner's implementation makes a spec pass, strict xfail turns it red ("XPASS(strict)"),
which is the signal to delete the marker below.
"""

from datetime import UTC, date, datetime
from decimal import Decimal

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from spark_jobs.engines.core.lots import Lot, LotTrade, roll_forward

pytestmark = pytest.mark.xfail(
    strict=True, raises=NotImplementedError, reason="HAND-BUILT tax-lot engine not written yet"
)
D = Decimal
DAY0, DAY1, DAY2 = date(2026, 3, 13), date(2026, 3, 16), date(2026, 3, 17)


def trade(
    tid: str,
    side: str,
    qty: str,
    px: str,
    comm: str = "0",
    minute: int = 0,
    day: date = DAY1,
    lot_ids: tuple[str, ...] = (),
) -> LotTrade:
    when = datetime(day.year, day.month, day.day, 14, minute, tzinfo=UTC)
    return LotTrade(tid, side, D(qty), D(px), D(comm), day, when, lot_ids)  # type: ignore[arg-type]


def domain_lots() -> list[Lot]:
    """Domain Doc 7.2: bought 100 @ 10, then 100 @ 12."""
    return [Lot("B1", DAY0, D(100), D(10)), Lot("B2", DAY1, D(100), D(12))]


def test_fifo_domain_example() -> None:
    result = roll_forward(domain_lots(), [trade("S1", "SELL", "150", "15", day=DAY2)], "FIFO")

    assert sum(c.realised for c in result.closures) == D(650)
    assert result.lots == [Lot("B2", DAY1, D(50), D(12))]


def test_hifo_domain_example() -> None:
    result = roll_forward(domain_lots(), [trade("S1", "SELL", "150", "15", day=DAY2)], "HIFO")

    assert sum(c.realised for c in result.closures) == D(550)
    assert result.lots == [Lot("B1", DAY0, D(50), D(10))]


def test_short_cover_realises_800() -> None:
    short = [Lot("SS1", DAY0, D(-500), D(50))]

    result = roll_forward(short, [trade("C1", "BUY_TO_COVER", "200", "46")], "FIFO")

    assert sum(c.realised for c in result.closures) == D(800)
    assert result.lots == [Lot("SS1", DAY0, D(-300), D(50))]


def test_sell_exceeding_long_quarantined() -> None:
    result = roll_forward(domain_lots(), [trade("S1", "SELL", "300", "15")], "FIFO")

    assert result.rejected == ["S1"]
    assert result.lots == domain_lots() and result.closures == []  # never flipped short


def test_buy_commission_is_in_the_cost_part22() -> None:
    result = roll_forward([], [trade("TR-0100", "BUY", "200", "112.00", "20.00")], "FIFO")

    assert result.lots == [Lot("TR-0100", DAY1, D(200), D("112.10"))]  # 22,420 / 200


def test_sell_commission_once_p03_example() -> None:
    """P03 §3: L1 1,000 @ 100.00, L2 200 @ 112.10; sell 1,100 @ 116.00 with 20 commission."""
    lots = [Lot("L1", DAY0, D(1000), D("100.00")), Lot("L2", DAY1, D(200), D("112.10"))]
    sell = [trade("S9", "SELL", "1100", "116.00", "20", day=DAY2)]

    fifo = roll_forward(lots, sell, "FIFO")
    hifo = roll_forward(lots, sell, "HIFO")

    assert sum(c.realised for c in fifo.closures) == D("16370.00")
    assert sum(c.realised for c in hifo.closures) == D("15160.00")
    assert fifo.lots == [Lot("L2", DAY1, D(100), D("112.10"))]
    assert hifo.lots == [Lot("L1", DAY0, D(100), D("100.00"))]


def test_specific_lot_relief() -> None:
    sell = [trade("S1", "SELL", "60", "15", lot_ids=("B2",))]

    result = roll_forward(domain_lots(), sell, "SPECIFIC")

    assert [(c.lot_id, c.quantity) for c in result.closures] == [("B2", D(60))]
    assert sum(c.realised for c in result.closures) == D(180)


def test_trades_apply_in_event_time_order() -> None:
    """A SELL booked before the BUY that covers it (by event_time) must be rejected."""
    trades = [trade("S1", "SELL", "50", "15", minute=1), trade("B9", "BUY", "50", "14", minute=2)]

    result = roll_forward([], trades, "FIFO")

    assert result.rejected == ["S1"] and [lot.lot_id for lot in result.lots] == ["B9"]


# ---- properties (P03 step 5) --------------------------------------------------------------------

quantities = st.integers(min_value=1, max_value=500)
prices = st.integers(min_value=1, max_value=200)


@settings(max_examples=100)
@given(st.lists(st.tuples(quantities, prices), min_size=1, max_size=6), prices)
def test_total_pnl_is_independent_of_method(buys: list[tuple[int, int]], sell_px: int) -> None:
    """Realised + unrealised (valued at the sell price) is the same for FIFO and HIFO."""
    lots = [Lot(f"L{i}", DAY0, D(q), D(p)) for i, (q, p) in enumerate(buys)]
    held = sum(q for q, _ in buys)
    sell = [trade("S", "SELL", str(max(1, held // 2)), str(sell_px), day=DAY2)]
    totals = []
    for method in ("FIFO", "HIFO"):
        r = roll_forward(lots, sell, method)
        unrealised = sum(lot.quantity * (D(sell_px) - lot.unit_cost) for lot in r.lots)
        totals.append(sum(c.realised for c in r.closures) + unrealised)
    assert totals[0] == totals[1]


@settings(max_examples=100)
@given(st.lists(st.tuples(st.sampled_from(["BUY", "SELL"]), quantities), min_size=1, max_size=8))
def test_quantity_equals_sum_of_accepted_trades(steps: list[tuple[str, int]]) -> None:
    trades = [trade(f"T{i}", side, str(q), "10", minute=i) for i, (side, q) in enumerate(steps)]

    result = roll_forward([], trades, "FIFO")

    accepted = [t for t in trades if t.trade_id not in result.rejected]
    signed = sum(t.quantity if t.side == "BUY" else -t.quantity for t in accepted)
    assert sum(lot.quantity for lot in result.lots) == signed

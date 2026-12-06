"""Tax-lot engine: lots, relief, realised P&L for one (book, security) on one date.

HAND-BUILT BY THE OWNER (decision #30, docs/reports/productivity-preregistration.md).
Claude wrote only this interface and the specs in pipelines/tests/engines/test_lots.py (marked
xfail until implemented). Do not let an agent fill in `roll_forward`.

Rules the specs check (P03 deep dive §3; Domain Doc 7.1-7.3):
1. Start from the open lots of d-1 (after the corporate actions of d). Apply today's trades in
   `event_time` order (ties: trade_id).
2. BUY opens a long lot (quantity > 0); SHORT_SELL opens a short lot (quantity < 0). The buy
   commission is part of the cost: 200 @ 112.00 + 20.00 commission -> unit cost 112.10. A short
   lot's unit cost is its sale price net of commission: (q x p - commission) / q.
3. SELL relieves long lots; BUY_TO_COVER relieves short lots. Order by the method:
   FIFO = (open_date, lot_id); HIFO = unit_cost descending, then (open_date, lot_id);
   SPECIFIC = the trade's `lot_ids`, in that order.
4. A SELL larger than the long position (or a cover larger than the short) is rejected: the trade
   id goes to `rejected` and the lots stay as they were before it. Never flip a position silently.
5. Realised per closure = q x (sell price - unit cost) for longs, q x (unit cost - cover price) for
   shorts (q positive). The closing trade's commission is subtracted once, allocated to its
   closures pro rata to quantity (the last closure takes the remainder so the parts sum exactly).
6. Amounts stay unrounded here (full Decimal precision); booking rounds later (money.book).
7. lot_id of a new lot = the trade_id that opened it (one trade opens at most one lot). A partly
   relieved lot keeps its lot_id, open_date and unit_cost.
"""

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Literal

Method = Literal["FIFO", "HIFO", "SPECIFIC"]
Side = Literal["BUY", "SELL", "SHORT_SELL", "BUY_TO_COVER"]


@dataclass(frozen=True)
class Lot:
    lot_id: str
    open_date: date
    quantity: Decimal  # signed: negative for a short lot
    unit_cost: Decimal  # local currency per share, commission included


@dataclass(frozen=True)
class LotTrade:
    """One current trade version of the day (trading.trades, as of k, not cancelled)."""

    trade_id: str
    side: Side
    quantity: Decimal  # unsigned, > 0
    price: Decimal
    commission: Decimal
    trade_date: date
    event_time: datetime
    lot_ids: tuple[str, ...] = ()  # SPECIFIC only: which lots to relieve, in order


@dataclass(frozen=True)
class Closure:
    lot_id: str
    closing_trade_id: str
    quantity: Decimal  # positive: how much of the lot was closed
    unit_cost: Decimal
    close_price: Decimal
    realised: Decimal  # after this closure's share of the commission, unrounded


@dataclass(frozen=True)
class RollResult:
    lots: list[Lot]  # open lots at the end of the day (quantity never 0)
    closures: list[Closure]
    rejected: list[str]  # trade ids refused by rule 4 (they go to quarantine)


def roll_forward(opening: list[Lot], trades: list[LotTrade], method: Method) -> RollResult:
    """Opening lots + today's trades -> closing lots, closures and rejected trades."""
    raise NotImplementedError(
        "HAND-BUILT by the owner (decision #30): implement the tax-lot engine"
    )

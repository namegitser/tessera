"""What the prime broker believes the fund holds (P05 step 3; deep dive §2).

The broker's view is derived from the SAME trades the fund books, never invented, so in a
fault-free world the only differences are legitimate ones (timing). It uses its own minimal
lifecycle over the raw trade events (dedup by event_id, the highest version wins, CANCEL removes
the trade): independent of the platform's conform_trades, so a conformance bug cannot hide itself
by appearing on both sides of the reconciliation.

- positions are on a SETTLE-date basis: a trade counts once settle_date <= D (a buy on D settling
  D+1 is missing today: the natural timing break);
- splits with ex-date in (base, D] are applied, unless the broker failed to apply one
  (PB_SPLIT_NOT_APPLIED);
- cash moves by settlements on their value date, and dividends on their PAY date (not the ex-date).
"""

from collections import defaultdict
from dataclasses import dataclass
from datetime import date
from decimal import Decimal

ZERO = Decimal(0)
SIGN = {"BUY": 1, "BUY_TO_COVER": 1, "SELL": -1, "SHORT_SELL": -1}


@dataclass(frozen=True)
class Event:
    event_id: str
    trade_id: str
    event_type: str  # NEW, AMEND, CANCEL, ALLOCATE, SETTLE
    version: int
    account_id: str
    security_id: str
    side: str
    quantity: Decimal  # unsigned
    price: Decimal
    commission: Decimal
    trade_date: date
    settle_date: date


@dataclass(frozen=True)
class Split:
    security_id: str
    ratio_num: Decimal
    ratio_den: Decimal
    ex_date: date


def current_trades(events: list[Event]) -> list[Event]:
    """Own lifecycle: one event per event_id; per trade the highest version; cancelled -> none."""
    unique = {e.event_id: e for e in events}
    latest: dict[str, Event] = {}
    for e in unique.values():
        if e.event_type not in ("NEW", "AMEND", "CANCEL"):
            continue  # ALLOCATE / SETTLE change no economics
        held = latest.get(e.trade_id)
        if held is None or e.version > held.version:
            latest[e.trade_id] = e
    return [e for e in latest.values() if e.event_type != "CANCEL"]


def believed_positions(
    base: dict[tuple[str, str], Decimal],
    base_date: date,
    events: list[Event],
    splits: list[Split],
    split_not_applied: set[str],
    as_of: date,
) -> dict[tuple[str, str], Decimal]:
    """Settle-date quantity per (account, security) at the close of `as_of`."""
    qty: dict[tuple[str, str], Decimal] = defaultdict(lambda: ZERO, base)
    for t in current_trades(events):
        if base_date < t.settle_date <= as_of:
            qty[(t.account_id, t.security_id)] += SIGN[t.side] * t.quantity
    for s in sorted(splits, key=lambda s: s.ex_date):
        if base_date < s.ex_date <= as_of and s.security_id not in split_not_applied:
            for key in [k for k in qty if k[1] == s.security_id]:
                qty[key] = qty[key] * s.ratio_num / s.ratio_den
    return {k: v for k, v in qty.items() if v != 0}


def believed_cash(
    opening: dict[str, Decimal],
    base_date: date,
    events: list[Event],
    dividends: list[tuple[str, Decimal, date]],
    as_of: date,
) -> dict[str, Decimal]:
    """Settled cash per account: settlements by value date; dividends on their pay date."""
    cash: dict[str, Decimal] = defaultdict(lambda: ZERO, opening)
    for t in current_trades(events):
        if base_date < t.settle_date <= as_of:
            gross = t.quantity * t.price
            # a buy pays price x quantity plus commission; a sell receives it less commission
            cash[t.account_id] += (
                -(gross + t.commission) if SIGN[t.side] > 0 else gross - t.commission
            )
    for account, amount, pay_date in dividends:
        if base_date < pay_date <= as_of:
            cash[account] += amount
    return dict(cash)

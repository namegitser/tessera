"""Corporate actions on the lots held into the ex-date (P03 step 7; deep dive §4; blueprint §6.4).

Pure functions, Decimal in and out. Applied to the open lots at the close of d-1 (the holders of
record), before the trades of d. Amounts stay unrounded: the journal books them (money.book).

- SPLIT / BONUS (forward, num >= den): every lot quantity x num/den, unit cost x den/num, open
  dates kept; total cost unchanged, so no value journal entry. A bonus issue 1-for-1 is ratio 2/1.
- SPLIT (reverse, num < den): same, then the position's fraction of a share is paid in cash at
  the post-split price ("cash in lieu"), taken from the lots in the book's relief order. Computed
  on the position, as brokers do, never per lot (that would create several fractions).
- DIVIDEND: entitlement = position at the prior close x amount. Its sign is the position's: a
  short owes the lender a MANUFACTURED dividend (expense + payable), never income.
- CASH_MERGER: every lot closed at the deal price; proceeds receivable, realised = proceeds - cost.
- Anything missing (ratio, amount, price) or unknown -> UNAPPLIED with a reason; the lots are left
  as they were for that action.
"""

from collections.abc import Callable
from dataclasses import dataclass, field, replace
from decimal import ROUND_DOWN, Decimal
from typing import Any

from spark_jobs.engines.core.lots import Lot, Method
from tessera_core.money import MONEY_CONTEXT

ZERO = Decimal(0)


@dataclass(frozen=True)
class Action:
    """One row of market.corporate_actions (as of k), for one security."""

    ca_id: str
    action_type: str  # SPLIT, BONUS, DIVIDEND, CASH_MERGER
    ratio_num: Decimal | None = None
    ratio_den: Decimal | None = None
    cash_amount: Decimal | None = None  # per share: dividend or merger cash
    cash_in_lieu_price: Decimal | None = None  # post-split price, for reverse splits


@dataclass(frozen=True)
class Entitlement:
    """Cash owed to (positive) or by (negative) the book because of an action."""

    ca_id: str
    kind: str  # DIVIDEND_RECEIVABLE, MANUFACTURED_DIVIDEND_PAYABLE, CASH_IN_LIEU, MERGER_PROCEEDS
    amount: Decimal  # unrounded
    realised: Decimal = ZERO  # realised P&L for disposals (cash in lieu, merger)


@dataclass(frozen=True)
class Adjusted:
    lots: list[Lot]
    entitlements: list[Entitlement] = field(default_factory=list)
    unapplied: list[tuple[str, str]] = field(default_factory=list)  # (ca_id, reason)
    applied: list[str] = field(default_factory=list)


def _order(method: Method) -> Callable[[Lot], tuple[Any, ...]]:
    """Which lot gives up a fraction first: the book's relief order (SPECIFIC uses FIFO here)."""
    if method == "HIFO":
        return lambda lot: (-lot.unit_cost, lot.open_date, lot.lot_id)
    return lambda lot: (lot.open_date, lot.lot_id)


def apply_split(lots: list[Lot], num: Decimal, den: Decimal) -> list[Lot]:
    """Quantity x num/den, unit cost x den/num; the product (total cost) is unchanged."""
    ctx = MONEY_CONTEXT
    return [
        replace(
            lot,
            quantity=ctx.divide(ctx.multiply(lot.quantity, num), den),
            unit_cost=ctx.divide(ctx.multiply(lot.unit_cost, den), num),
        )
        for lot in lots
    ]


def _cash_in_lieu(
    lots: list[Lot], price: Decimal, method: Method, ca_id: str
) -> tuple[list[Lot], Entitlement | None]:
    """Sell the position's fractional share (toward zero) at `price`, from lots in relief order."""
    total = sum((lot.quantity for lot in lots), ZERO)
    fraction = total - total.to_integral_value(rounding=ROUND_DOWN)  # same sign as the position
    if fraction == 0:
        return lots, None
    remaining, cost = fraction, ZERO
    taken: dict[str, Decimal] = {}  # lot_id -> quantity given up
    for lot in sorted(lots, key=_order(method)):
        if remaining == 0:
            break
        take = remaining if abs(remaining) <= abs(lot.quantity) else lot.quantity
        taken[lot.lot_id] = take
        cost += MONEY_CONTEXT.multiply(take, lot.unit_cost)
        remaining -= take
    kept = [
        replace(lot, quantity=lot.quantity - taken.get(lot.lot_id, ZERO))
        for lot in lots  # original order
        if lot.quantity - taken.get(lot.lot_id, ZERO) != 0
    ]
    amount = MONEY_CONTEXT.multiply(fraction, price)
    return kept, Entitlement(ca_id, "CASH_IN_LIEU", amount, amount - cost)


def dividend_entitlement(
    quantity: Decimal, per_share: Decimal, ca_id: str = ""
) -> list[Entitlement]:
    """Signed entitlement of a position at the prior close: income for a long, a manufactured
    dividend payable (expense) for a short. Never abs(quantity)."""
    amount = MONEY_CONTEXT.multiply(quantity, per_share)
    if amount > 0:
        return [Entitlement(ca_id, "DIVIDEND_RECEIVABLE", amount)]
    if amount < 0:
        return [Entitlement(ca_id, "MANUFACTURED_DIVIDEND_PAYABLE", amount)]
    return []


def adjust(lots: list[Lot], actions: list[Action], method: Method) -> Adjusted:
    """Apply one security's actions of the day, in order, to its lots of the prior close."""
    entitlements: list[Entitlement] = []
    unapplied: list[tuple[str, str]] = []
    applied: list[str] = []
    for action in actions:
        kind = action.action_type
        if kind in ("SPLIT", "BONUS"):
            num, den = action.ratio_num, action.ratio_den
            if num is None or den is None or num <= 0 or den <= 0:
                unapplied.append((action.ca_id, "missing split ratio"))
                continue
            if num < den and action.cash_in_lieu_price is None:
                unapplied.append((action.ca_id, "no price for cash in lieu"))
                continue
            lots = apply_split(lots, num, den)
            if num < den and action.cash_in_lieu_price is not None:
                lots, cil = _cash_in_lieu(lots, action.cash_in_lieu_price, method, action.ca_id)
                entitlements += [cil] if cil else []
        elif kind == "DIVIDEND":
            if action.cash_amount is None:
                unapplied.append((action.ca_id, "missing dividend amount"))
                continue
            held = sum((lot.quantity for lot in lots), ZERO)
            entitlements += dividend_entitlement(held, action.cash_amount, action.ca_id)
        elif kind == "CASH_MERGER":
            if action.cash_amount is None:
                unapplied.append((action.ca_id, "missing merger cash amount"))
                continue
            held = sum((lot.quantity for lot in lots), ZERO)
            cost = sum((MONEY_CONTEXT.multiply(lot.quantity, lot.unit_cost) for lot in lots), ZERO)
            proceeds = MONEY_CONTEXT.multiply(held, action.cash_amount)
            entitlements.append(
                Entitlement(action.ca_id, "MERGER_PROCEEDS", proceeds, proceeds - cost)
            )
            lots = []
        else:
            unapplied.append((action.ca_id, f"unsupported action type {kind}"))
            continue
        applied.append(action.ca_id)
    return Adjusted(lots, entitlements, unapplied, applied)

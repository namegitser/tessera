"""Double-entry journal (P03 §5; chart of accounts in docs/accounting/chart-of-accounts.md).

Every entry balances: sum(debit) == sum(credit), every line has exactly one side non-zero and no
negative amounts. Builders take booked (rounded) amounts and choose the side from the sign, so a
negative dividend becomes a manufactured-dividend expense, a fall in value a debit to 4200, etc.
"""

from dataclasses import dataclass
from decimal import Decimal

ZERO = Decimal(0)


@dataclass(frozen=True)
class Line:
    account: str
    debit: Decimal = ZERO
    credit: Decimal = ZERO


@dataclass(frozen=True)
class Entry:
    entry_id: str
    event_type: str
    lines: tuple[Line, ...]


def entry(
    entry_id: str,
    event_type: str,
    debits: list[tuple[str, Decimal]],
    credits: list[tuple[str, Decimal]],
) -> Entry:
    """An entry from (account, amount) pairs; zero amounts are dropped."""
    lines = [Line(a, debit=x) for a, x in debits if x != 0]
    lines += [Line(a, credit=x) for a, x in credits if x != 0]
    return Entry(entry_id, event_type, tuple(lines))


def _signed(
    account: str, amount: Decimal
) -> tuple[list[tuple[str, Decimal]], list[tuple[str, Decimal]]]:
    """A signed movement on one account: positive = debit, negative = credit."""
    return ([(account, amount)], []) if amount > 0 else ([], [(account, -amount)])


def balanced(e: Entry) -> bool:
    one_side = all(
        (line.debit > 0) != (line.credit > 0) and line.debit >= 0 and line.credit >= 0
        for line in e.lines
    )
    return one_side and sum((x.debit for x in e.lines), ZERO) == sum(
        (x.credit for x in e.lines), ZERO
    )


def buy_entry(entry_id: str, cost: Decimal) -> Entry:
    """Trade date: Dr 1100 Investments at cost / Cr 2000 Payable for securities purchased."""
    return entry(entry_id, "BUY", [("1100", cost)], [("2000", cost)])


def dividend_entry(entry_id: str, amount: Decimal) -> Entry:
    """Ex-date. Long: Dr 1210 Dividend receivable / Cr 4000 Dividend income. Short (negative):
    Dr 5030 Manufactured dividend expense / Cr 2130 Manufactured dividend payable."""
    if amount >= 0:
        return entry(entry_id, "DIVIDEND", [("1210", amount)], [("4000", amount)])
    return entry(entry_id, "MANUFACTURED_DIVIDEND", [("5030", -amount)], [("2130", -amount)])


def mtm_entries(
    entry_id: str, security_id: str, price_change: Decimal, fx_change: Decimal, short: bool
) -> list[Entry]:
    """Mark to market: the position account (1150 long, 2050 short) moves by price + FX; the
    income side splits into 4200 change in unrealised (price) and 4210 FX translation."""
    position = "2050" if short else "1150"
    debits, credits = _signed(position, price_change + fx_change)
    d2, c2 = _signed("4200", -price_change)  # a gain is a credit to income
    d3, c3 = _signed("4210", -fx_change)
    e = entry(entry_id, f"MTM:{security_id}", debits + d2 + d3, credits + c2 + c3)
    return [e] if e.lines else []


def net_assets(opening: dict[str, Decimal], entries: list[Entry]) -> Decimal:
    """Balance-sheet accounts (1xxx assets, 2xxx liabilities) as debit minus credit: opening
    balances plus today's lines."""
    total = sum((v for a, v in opening.items() if a[0] in "12"), ZERO)
    for e in entries:
        total += sum((x.debit - x.credit for x in e.lines if x.account[0] in "12"), ZERO)
    return total


def posting(
    entry_id: str, event_type: str, legs: list[tuple[str, Decimal]], plug_account: str
) -> Entry:
    """An entry from signed legs (positive = debit, negative = credit) plus a balancing leg on
    `plug_account` equal to minus their sum. Balanced by construction even when each leg was
    rounded separately: the plug is the realised P&L, the payable, the income, etc."""
    plug = -sum((amount for _, amount in legs), ZERO)
    debits = [(a, x) for a, x in [*legs, (plug_account, plug)] if x > 0]
    credits = [(a, -x) for a, x in [*legs, (plug_account, plug)] if x < 0]
    return entry(entry_id, event_type, debits, credits)

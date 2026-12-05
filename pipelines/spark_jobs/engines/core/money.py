"""The rounding policy of the fund engines (ADR 0007; P03 deep dive §2).

Built on tessera_core.money (Decimal only, 38-digit context, ROUND_HALF_UP). This module names the
booking points so every engine rounds the same way, once:
- prices, FX and interest rates: never rounded (source precision);
- intermediate products (q x p, P x r x days / 360): full precision, not rounded;
- booked amounts (journal lines, accrual bookings, MV per position line): `book` -> 0.01;
- NAV per share: `nav_per_share` -> 0.0001;
- class allocations: `allocate` rounds each class, the last class takes the remainder.
"""

from decimal import ROUND_HALF_UP, Decimal, localcontext

from tessera_core.money import MONEY_CONTEXT, to_money

CENT = Decimal("0.01")
NAV_PS = Decimal("0.0001")

D = to_money  # D("112.10"); D(0.1) raises TypeError: a float is not money


def book(amount: Decimal) -> Decimal:
    """Round a booked amount to the currency minor unit (USD, INR: 2 dp), half away from zero."""
    return amount.quantize(CENT, rounding=ROUND_HALF_UP, context=MONEY_CONTEXT)


def nav_per_share(nav: Decimal, shares: Decimal) -> Decimal:
    """NAV / shares, rounded once to 4 dp (Part 22: 16.0981, 16.1658)."""
    with localcontext(MONEY_CONTEXT):
        return (nav / shares).quantize(NAV_PS, rounding=ROUND_HALF_UP)


def allocate(total: Decimal, weights: list[Decimal]) -> list[Decimal]:
    """Split a booked total by weights: each share rounded to 0.01, the last takes the remainder,
    so the parts always sum exactly to `total` (P03 §2 "class allocations")."""
    if not weights or sum(weights) <= 0:
        raise ValueError("weights must be non-empty and sum to a positive number")
    with localcontext(MONEY_CONTEXT):
        whole = sum(weights)
        parts = [book(total * w / whole) for w in weights[:-1]]
    return [*parts, total - sum(parts, Decimal(0))]

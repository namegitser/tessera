"""Day counts and loan interest (P10 step 2; Domain Doc 10.3; Tech Doc 7.4).

Interest = principal x all-in rate x days / year basis, computed from UNROUNDED terms and rounded
ONCE to cents (ROUND_HALF_UP). Rounding the daily accrual first and multiplying "finds" breaks that
are only rounding: 156.94 x 91 = 14,281.54, 40 cents below the true 14,281.94. The convention is a
stored loan attribute, never guessed by a model.
"""

from datetime import date
from decimal import ROUND_HALF_UP, Decimal, localcontext

YEAR_BASIS = {"ACT/360": 360, "ACT/365": 365}
CENT = Decimal("0.01")


def period_days(start: date, end: date) -> int:
    """Actual days from start (inclusive) to end (exclusive)."""
    return (end - start).days


def raw_interest(
    principal: Decimal, rate: Decimal, days: int, convention: str = "ACT/360"
) -> Decimal:
    """Unrounded interest at 50 significant digits (linear in principal and days)."""
    with localcontext() as ctx:
        ctx.prec = 50
        return principal * rate * days / YEAR_BASIS[convention]


def interest(principal: Decimal, rate: Decimal, days: int, convention: str = "ACT/360") -> Decimal:
    """Period interest rounded once to cents."""
    return raw_interest(principal, rate, days, convention).quantize(CENT, rounding=ROUND_HALF_UP)


def all_in_rate(reference: Decimal, spread: Decimal, floor: Decimal | None = None) -> Decimal:
    """Reference rate (never below the floor) plus spread."""
    return (reference if floor is None else max(reference, floor)) + spread

"""Exact money arithmetic.

Rules (blueprint §1.4 "Decimal, never float, for money"):
- Build amounts from strings or ints, never floats: Decimal(0.1) is 0.1000000000000000055511...
- Compute under MONEY_CONTEXT (38 significant digits, the DECIMAL(38,10) convention).
- Round once, at the point an amount is booked, with ROUND_HALF_UP.
"""

from decimal import ROUND_HALF_UP, Context, Decimal

MONEY_CONTEXT = Context(prec=38, rounding=ROUND_HALF_UP)


def to_money(x: str | int | Decimal) -> Decimal:
    """Convert to Decimal, refusing floats (and bools, which are ints in Python)."""
    if isinstance(x, bool) or not isinstance(x, str | int | Decimal):
        raise TypeError(f"money must be str, int or Decimal, got {type(x).__name__}")
    return Decimal(x)


def round_money(x: Decimal, places: int = 2) -> Decimal:
    """Round half-up to `places` decimals: 2 for booked amounts, 4 for NAV per share."""
    return x.quantize(Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP, context=MONEY_CONTEXT)

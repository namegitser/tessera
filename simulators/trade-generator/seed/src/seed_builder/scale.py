"""Scales filing values to a book's target size (P01 "Seeding a realistic portfolio")."""

from collections.abc import Mapping
from decimal import ROUND_FLOOR, Decimal, localcontext

from tessera_core.money import MONEY_CONTEXT


def seed_quantities(
    values: Mapping[str, Decimal],
    prices: Mapping[str, Decimal],
    lots: Mapping[str, Decimal],
    book_size: Decimal,
) -> dict[str, Decimal]:
    """q_i = floor(w_i * book_size / (P_i * lot_i)) * lot_i, with w_i = V_i / sum(V).

    V_i is signed (shorts negative), so sum(V) is the filing's NET value and weights sum to 1:
    a long/short fund ends up e.g. 146 % long and -46 % short of the book. Rounding is always
    toward minus infinity, so the book's net exposure never exceeds its target and each holding
    misses its own target by less than one lot.
    """
    net = sum(values.values(), Decimal(0))
    if net <= 0:
        raise ValueError("weights need a positive net filing value")
    quantities: dict[str, Decimal] = {}
    with localcontext(MONEY_CONTEXT):
        for key in sorted(values):
            # Multiply before dividing: one division, no intermediate rounded weight.
            lots_wanted = values[key] * book_size / (net * prices[key] * lots[key])
            quantities[key] = lots_wanted.to_integral_value(rounding=ROUND_FLOOR) * lots[key]
    return quantities

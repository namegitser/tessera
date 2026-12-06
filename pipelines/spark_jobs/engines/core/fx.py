"""FX translation to the base currency (USD) and the exact price/FX split (P03 §7; Domain 12.3).

Rates are stored as quoted: USD/INR = 84.50 means 84.50 rupees per dollar. The only conversion
path is `to_base` (local / rate). The split of a base-value change has no cross term:
  Q P1 X1 - Q P0 X0 = Q (P1 - P0) X0  [price effect, at yesterday's rate]
                    + Q P1 (X1 - X0)  [FX effect, on today's local value],  X = 1 / rate.
"""

from decimal import Decimal

from tessera_core.money import MONEY_CONTEXT


def to_base(local: Decimal, rate: Decimal) -> Decimal:
    """Local amount -> USD with a 'local per 1 USD' rate (unrounded)."""
    return MONEY_CONTEXT.divide(local, rate)


def fx_split(
    quantity: Decimal, p0: Decimal, p1: Decimal, rate0: Decimal, rate1: Decimal
) -> tuple[Decimal, Decimal]:
    """(price effect, FX effect) in USD for `quantity` held from yesterday to today."""
    ctx = MONEY_CONTEXT
    x0, x1 = ctx.divide(Decimal(1), rate0), ctx.divide(Decimal(1), rate1)
    price = ctx.multiply(ctx.multiply(quantity, p1 - p0), x0)
    fx = ctx.multiply(ctx.multiply(quantity, p1), x1 - x0)
    return price, fx

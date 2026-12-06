"""Management and performance fees (P03 §8 steps 2-3; Domain 13).

Management fee: annual rate x the previous NAV x days / 365 (365 for fees, 360 for SOFR loans:
mixing them is a classic bug). Performance fee, per class, as if the period ended today:
balance = rate x max(0, NAV per share before performance fee - HWM) x shares; the daily accrual is
the change in the balance, so it reverses when NAV falls, but the balance is never below zero.
Equalisation / series accounting are out of scope (blueprint §1.3).
"""

from decimal import Decimal

from spark_jobs.engines.core.money import book
from tessera_core.money import MONEY_CONTEXT

FEE_YEAR = Decimal(365)


def mgmt_fee(annual_rate: Decimal, nav_prev: Decimal, days: int) -> Decimal:
    ctx = MONEY_CONTEXT
    return book(
        ctx.divide(ctx.multiply(ctx.multiply(annual_rate, nav_prev), Decimal(days)), FEE_YEAR)
    )


def perf_fee_balance(
    rate: Decimal, navps_before_perf: Decimal, hwm: Decimal, shares: Decimal
) -> Decimal:
    gain = max(Decimal(0), navps_before_perf - hwm)
    return book(MONEY_CONTEXT.multiply(MONEY_CONTEXT.multiply(rate, gain), shares))

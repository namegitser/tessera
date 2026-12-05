"""Daily accruals: loan interest, PIK, borrow fees, debit interest (P03 §6; Domain 9-10).

All amounts unrounded (full 38-digit precision) until booked. Bookings within an interest period
use the cumulative method (ADR 0007): book the rounded running total minus what was already booked,
so the period's bookings sum exactly to the correctly rounded period amount (no 40-cent quarter).
"""

from decimal import Decimal

from spark_jobs.engines.core.money import book
from tessera_core.money import MONEY_CONTEXT

DAYS_IN_YEAR = Decimal(360)
ZERO = Decimal(0)


def act360(base: Decimal, annual_rate: Decimal, days: int) -> Decimal:
    """base x rate x days / 360, unrounded (500,000 x 11.30% / 360 = 156.9444...)."""
    ctx = MONEY_CONTEXT
    return ctx.divide(ctx.multiply(ctx.multiply(base, annual_rate), Decimal(days)), DAYS_IN_YEAR)


def cumulative_bookings(daily: list[Decimal]) -> list[Decimal]:
    """Unrounded daily accruals of one period -> the booking for each day (rounded cumulatives)."""
    bookings, running, booked = [], ZERO, ZERO
    for amount in daily:
        running += amount
        today = book(running) - booked
        bookings.append(today)
        booked += today
    return bookings


def pik_capitalisation(principal: Decimal, daily_pik: list[Decimal]) -> tuple[Decimal, Decimal]:
    """PIK accrued over a period is capitalised: (new principal, booked PIK receivable moved).
    2% x 500,000 / 360 x 91 = 2,527.78 -> principal 502,527.78 (Domain 10.4)."""
    receivable = sum(cumulative_bookings(daily_pik), ZERO)
    return principal + receivable, receivable


def borrow_fee(short_mv_prior_close: Decimal, annual_rate: Decimal, days: int) -> Decimal:
    """Fee on a short's market value at the PREVIOUS close (24,000 x 0.50% / 360 = 0.3333...).
    Returned positive (an expense); the short's MV is negative."""
    return act360(abs(short_mv_prior_close), annual_rate, days)


def debit_interest(cash_balance: Decimal, annual_rate: Decimal, days: int) -> Decimal:
    """Interest on a negative prime-broker cash balance (positive = an expense); none if >= 0."""
    if cash_balance >= 0:
        return ZERO
    return act360(-cash_balance, annual_rate, days)

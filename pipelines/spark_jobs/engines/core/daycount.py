"""Which calendar days a business date accrues (P03 §6; ADR 0007 accrual-day policy).

ACT/360 accrues every calendar day, but NAV runs only on business days. Business date d accrues the
days in [d, next business day): Monday 1 day, Friday 3 (Fri, Sat, Sun), the day before a holiday
includes the holiday. Applied to every accrual type, so Part 22's Monday accrues one day.
"""

from collections.abc import Collection
from datetime import date, timedelta


def is_business_day(d: date, holidays: Collection[date]) -> bool:
    return d.weekday() < 5 and d not in holidays


def next_business_day(d: date, holidays: Collection[date]) -> date:
    nxt = d + timedelta(days=1)
    while not is_business_day(nxt, holidays):
        nxt += timedelta(days=1)
    return nxt


def accrual_days(d: date, holidays: Collection[date]) -> int:
    """Calendar days accrued by business date d: [d, next business day)."""
    return (next_business_day(d, holidays) - d).days

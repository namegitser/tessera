"""Daily returns for risk_mart.returns_daily (phase doc deep dive §1, steps 1–3; blueprint §8.1).

Exact Decimal arithmetic, no NumPy: the Spark job that builds the mart imports this module, and
the float64 boundary (ADR 0018) belongs to the engine, not to the mart builder. Simple returns
(not log returns), because the engine revalues positions: P&L = Σ value × r.

- Total return on a close-to-close step: r = s × (P_t + D) / P_prev − 1, where s is the product of
  split ratios (2-for-1 → 2) and D the cash dividends per share that went ex in (prev, t]. So a
  split is not a −50% loss and an ex-dividend drop is not a loss either.
- Union calendar: weekdays on which at least one market is open. A security whose market is shut
  that day gets return 0 (`is_filled`, quality HOLIDAY); the next close covers both days. A
  missing close on an open day is also filled with 0 but flagged STALE:<n>d, because a stale
  price fakes low volatility (pitfall 2) and a reviewer must see it.
- FX: rates are quoted local per 1 USD (USD/INR 84.50). The USD value of one unit of local
  currency is 1/rate, so r_fx = (1/rate_t) / (1/rate_prev) − 1 = rate_prev / rate_t − 1.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal

from tessera_core.money import MONEY_CONTEXT

ONE = Decimal(1)
ZERO = Decimal(0)


@dataclass(frozen=True)
class Close:
    """The close chosen by the pricing hierarchy for one security and day."""

    price: Decimal
    source: str
    known_from: datetime  # knowledge time of the silver price row (bitemporal link)


@dataclass(frozen=True)
class DailyReturn:
    business_date: date
    return_local: Decimal
    adj_factor: Decimal  # cumulative split/dividend factor since the first close in the series
    price_source: str
    price_quality: str  # OK, HOLIDAY, STALE:<n>d
    is_filled: bool  # True when the return was set to 0 (no close that day)
    known_from: datetime


def local_return(
    price: Decimal, prev_price: Decimal, split_ratio: Decimal = ONE, dividend: Decimal = ZERO
) -> Decimal:
    """Total return over one close-to-close step, adjusted for splits and dividends."""
    ctx = MONEY_CONTEXT
    return ctx.subtract(ctx.divide(ctx.multiply(split_ratio, price + dividend), prev_price), ONE)


def fx_return(prev_rate: Decimal, rate: Decimal) -> Decimal:
    """Return of one unit of local currency in USD, from two local-per-USD quotes."""
    return MONEY_CONTEXT.divide(prev_rate, rate) - ONE


def base_return(r_local: Decimal, r_fx: Decimal) -> Decimal:
    """USD return: (1 + local)(1 + fx) − 1."""
    return MONEY_CONTEXT.multiply(ONE + r_local, ONE + r_fx) - ONE


def union_calendar(start: date, end: date, closed: Mapping[str, set[date]]) -> list[date]:
    """Weekdays in [start, end] on which at least one market (MIC → holidays) is open."""
    days, d = [], start
    while d <= end:
        if d.weekday() < 5 and not all(d in holidays for holidays in closed.values()):
            days.append(d)
        d += timedelta(days=1)
    return days


def security_returns(
    calendar: list[date],
    closes: Mapping[date, Close],
    splits: Mapping[date, Decimal],
    dividends: Mapping[date, Decimal],
    holidays: set[date],
) -> list[DailyReturn]:
    """One row per calendar day after the security's first close (oldest first).

    `splits` and `dividends` are keyed by ex-date; an ex-date with no close (a holiday) is applied
    on the next close, because the price drop shows up there.
    """
    rows: list[DailyReturn] = []
    prev: Close | None = None
    prev_date: date | None = None
    factor = ONE
    for d in calendar:
        today = closes.get(d)
        if prev is None or prev_date is None:
            prev, prev_date = today, (d if today else None)
            continue
        if today is None:  # no close: fill with 0 and say why
            quality = "HOLIDAY" if d in holidays else f"STALE:{(d - prev_date).days}d"
            rows.append(DailyReturn(d, ZERO, factor, prev.source, quality, True, prev.known_from))
            continue
        s, div = ONE, ZERO
        for ex, ratio in splits.items():
            if prev_date < ex <= d:
                s *= ratio
        for ex, cash in dividends.items():
            if prev_date < ex <= d:
                div += cash
        r = local_return(today.price, prev.price, s, div)
        # Daily factor s × (P + D) / P, so that P_t × adj_factor_t is a total-return index.
        factor = MONEY_CONTEXT.multiply(
            factor, MONEY_CONTEXT.divide(s * (today.price + div), today.price)
        )
        rows.append(DailyReturn(d, r, factor, today.source, "OK", False, today.known_from))
        prev, prev_date = today, d
    return rows


def fx_returns(calendar: list[date], rates: Mapping[date, Decimal]) -> dict[date, Decimal]:
    """FX return per calendar day, from the latest rate dated on or before each day (FRED lags).

    Days before the second available rate are absent: a missing rate is never defaulted to 1.
    """
    out: dict[date, Decimal] = {}
    dated = sorted(rates.items())
    prev_rate: Decimal | None = None
    i, current = 0, None
    for d in calendar:
        while i < len(dated) and dated[i][0] <= d:
            current = dated[i][1]
            i += 1
        if current is not None and prev_rate is not None:
            out[d] = fx_return(prev_rate, current)
        prev_rate = current
    return out

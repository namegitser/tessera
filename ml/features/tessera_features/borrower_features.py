"""Credit features per loan and date (P08 "Tables": borrower_features; deep dive §7).

`history` is the loan's quarterly financials known at k(D), oldest first; the last row is the
latest quarter. Covenant headroom is (limit - actual) / limit for leverage (a maximum) and
(actual - limit) / limit for interest cover (a minimum); the tightest one is reported.
"""

from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Any

FEATURE_SET_VERSION = "borrower_fs_v1"


@dataclass(frozen=True)
class Financials:
    period_end: date
    total_debt: Decimal
    ebitda_ltm: Decimal
    interest_expense: Decimal  # annual
    cash: Decimal
    revenue: Decimal
    leverage_limit: Decimal | None
    interest_cover_limit: Decimal | None


def _div(a: Decimal, b: Decimal) -> float | None:
    return None if b == 0 else float(a / b)


def borrower_features(
    history: list[Financials], principal: Decimal | None, rate_change: Decimal | None
) -> dict[str, Any]:
    now = history[-1]
    leverage = _div(now.total_debt, now.ebitda_ltm)
    cover = _div(now.ebitda_ltm, now.interest_expense)
    prev = history[-2] if len(history) > 1 else None
    prev_lev = None if prev is None else _div(prev.total_debt, prev.ebitda_ltm)
    year_ago = next(
        (f for f in history if (f.period_end.year, f.period_end.month)
         == (now.period_end.year - 1, now.period_end.month)),
        None,
    )  # fmt: skip
    headrooms = []
    if leverage is not None and now.leverage_limit:
        headrooms.append((float(now.leverage_limit) - leverage) / float(now.leverage_limit))
    if cover is not None and now.interest_cover_limit:
        headrooms.append(
            (cover - float(now.interest_cover_limit)) / float(now.interest_cover_limit)
        )
    return {
        "period_end": now.period_end,
        "leverage": leverage,
        "leverage_trend_qoq": None if leverage is None or prev_lev is None else leverage - prev_lev,
        "interest_coverage": cover,
        "liquidity_months": _div(now.cash, now.interest_expense / 12),
        "covenant_headroom_pct": min(headrooms) if headrooms else None,
        "revenue_growth_yoy": (
            None
            if year_ago is None or year_ago.revenue == 0
            else float(now.revenue / year_ago.revenue - 1)
        ),
        "rate_reset_interest_delta": (
            None
            if principal is None or rate_change is None
            else _div(principal * rate_change, now.ebitda_ltm)
        ),
        "feature_set_version": FEATURE_SET_VERSION,
    }

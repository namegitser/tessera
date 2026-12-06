"""Break features, one plain function per row (P08 "Tables": ml_features.break_features).

The Spark job gathers each break's context as known at k(D) and calls `break_features`; the
Phase 09 server will call the same function, so training and serving cannot drift apart.
Money arrives as Decimal; ratios leave as float because they are model inputs, not books.
"""

import math
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal
from typing import Any

FEATURE_SET_VERSION = "break_fs_v1"
CA_WINDOW_BD = 3
RATE_WINDOW_BD = 60


@dataclass(frozen=True)
class BreakRow:
    """The recon.breaks columns the features read."""

    break_id: str
    natural_key: str
    business_date: date
    recon_type: str
    break_type: str
    counterparty_id: str
    account_id: str
    book_id: str | None
    security_id: str | None
    internal_qty: Decimal | None
    external_qty: Decimal | None
    internal_price: Decimal | None
    external_price: Decimal | None
    diff_local: Decimal | None
    qty_effect_local: Decimal | None
    diff_base: Decimal | None
    rule_cause_hint: str | None


@dataclass(frozen=True)
class BreakContext:
    """Facts about the break's book and security, all as known at k(D)."""

    security_type: str | None
    last_trade_date: date | None  # latest trade_date in this book/security
    ca_ex_dates: list[date]  # ex-dates of corporate actions on the security
    prior_break_dates: list[date]  # business dates of earlier breaks on the security
    open_yesterday: bool  # same natural key open at the previous business date's cutoff


def business_days_between(start: date, end: date) -> int:
    """Weekdays after start up to and including end; negative when end is before start."""
    if end < start:
        return -business_days_between(end, start)
    days, d = 0, start
    while d < end:
        d += timedelta(days=1)
        days += d.weekday() < 5
    return days


def break_kind(recon_type: str, break_type: str) -> str:
    if recon_type == "CASH_BALANCE":
        return "CASH"
    if break_type in ("EXTERNAL_ONLY", "INTERNAL_ONLY"):
        return "ONE_SIDED"
    return break_type  # QUANTITY, PRICE, MARKET_VALUE


def _ratio(num: Decimal | None, den: Decimal | None) -> float | None:
    return None if num is None or den is None or den == 0 else float(num / den)


def break_features(b: BreakRow, ctx: BreakContext) -> dict[str, Any]:
    d = b.business_date
    amount = b.diff_base
    price_ratio = _ratio(b.internal_price, b.external_price)
    recent = [
        x for x in ctx.prior_break_dates if x < d and business_days_between(x, d) <= RATE_WINDOW_BD
    ]
    return {
        "security_type": "CASH" if b.recon_type == "CASH_BALANCE" else ctx.security_type,
        "break_kind": break_kind(b.recon_type, b.break_type),
        "break_amount_base": amount,
        "log_abs_amount": None if amount is None else math.log1p(float(abs(amount))),
        "amount_sign": None if amount is None else (amount > 0) - (amount < 0),
        "days_since_trade": (
            None if ctx.last_trade_date is None else business_days_between(ctx.last_trade_date, d)
        ),
        "ca_within_3d": any(
            abs(business_days_between(d, x)) <= CA_WINDOW_BD for x in ctx.ca_ex_dates
        ),
        "qty_ratio": _ratio(b.internal_qty, b.external_qty),
        "frac_mv_from_qty": _ratio(b.qty_effect_local, b.diff_local),
        "price_diff_bp": None if price_ratio is None else (price_ratio - 1) * 10_000,
        # Recon already proved it (difference == unsettled trades): reuse the rule, one owner.
        "unsettled_qty_match": b.rule_cause_hint == "TIMING",
        "sec_break_rate_60d": len(recent) / RATE_WINDOW_BD,
        "existed_yesterday": ctx.open_yesterday,
        "feature_set_version": FEATURE_SET_VERSION,
    }

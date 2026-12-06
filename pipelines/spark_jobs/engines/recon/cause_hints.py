"""Rule-based cause hints (P05 deep dive §9): only causes the data can PROVE, with evidence.

    TIMING              the fund's unsettled trades (trade_date <= D < settle_date) for the
                        position sum EXACTLY to the quantity difference (settle-date broker view)
    MISSED_CORP_ACTION  a split / reverse split with ex_date within the window, and one side's
                        quantity adjusted by the ratio (truncated, sign kept) equals the other's

A hint never changes a break's status; Phase 08's classifier predicts causes for the rest.
"""

from dataclasses import dataclass
from datetime import date
from decimal import ROUND_DOWN, ROUND_HALF_EVEN, Decimal
from typing import Any

from spark_jobs.engines.recon.model import business_days_between


@dataclass(frozen=True)
class UnsettledTrade:
    trade_id: str
    signed_qty: Decimal  # + buy, - sell
    trade_date: date
    settle_date: date


@dataclass(frozen=True)
class SplitAction:
    ca_id: str
    ratio_num: Decimal  # new shares ...
    ratio_den: Decimal  # ... per old shares (2-for-1: 2/1; 1-for-10 reverse: 1/10)
    ex_date: date


def timing_hint(
    dq: Decimal, trades: list[UnsettledTrade], business_date: date
) -> tuple[str, dict[str, Any]] | None:
    open_trades = sorted(
        (t for t in trades if t.trade_date <= business_date < t.settle_date),
        key=lambda t: t.trade_id,
    )
    if open_trades and sum((t.signed_qty for t in open_trades), Decimal(0)) == dq:
        return "TIMING", {
            "trade_ids": [t.trade_id for t in open_trades],
            "settle_dates": [t.settle_date.isoformat() for t in open_trades],
        }
    return None


def _adjust(qty: Decimal, ratio: Decimal) -> Decimal:
    """Apply a split ratio, dropping the fraction (paid as cash in lieu) and keeping the sign."""
    whole = (abs(qty) * ratio).to_integral_value(rounding=ROUND_DOWN)
    return -whole if qty < 0 else whole


def split_hint(
    q_fund: Decimal,
    q_ext: Decimal,
    actions: list[SplitAction],
    business_date: date,
    window_bd: int,
) -> tuple[str, dict[str, Any]] | None:
    """Either side may have missed the action: the counterparty (fund = adjust(ext)) or the fund
    (ext = adjust(fund))."""
    for a in sorted(actions, key=lambda a: (a.ex_date, a.ca_id)):
        if a.ex_date > business_date or business_days_between(a.ex_date, business_date) > window_bd:
            continue
        ratio = a.ratio_num / a.ratio_den
        missed_by = (
            "COUNTERPARTY"
            if _adjust(q_ext, ratio) == q_fund
            else "FUND"
            if _adjust(q_fund, ratio) == q_ext
            else None
        )
        if missed_by and q_ext != 0:
            observed = (q_fund / q_ext).quantize(Decimal("0.001"), rounding=ROUND_HALF_EVEN)
            return "MISSED_CORP_ACTION", {
                "action_id": a.ca_id,
                "ex_date": a.ex_date.isoformat(),
                "ratio": str(observed),
                "missed_by": missed_by,
            }
    return None

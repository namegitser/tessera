"""NAV per share class, daily return and the NAV status machine (P03 §8 steps 4-6).

Fund P&L before class fees is allocated to classes by their capital at the start of the day; each
class then bears its own management and performance fees (Domain 13.5). Allocations round each
class to 0.01 and give the last class the remainder, so classes sum to the fund to the cent.
"""

from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal

from spark_jobs.engines.core.fees import mgmt_fee, perf_fee_balance
from spark_jobs.engines.core.money import allocate, nav_per_share
from tessera_core.money import MONEY_CONTEXT

RETURN_PLACES = Decimal("0.0000001")  # returns kept to 0.001 bp
TOLERANCE = Decimal("0.02")  # equity books (blueprint §6.7)


@dataclass(frozen=True)
class ClassState:
    """A share class at the close of the previous business day."""

    class_id: str
    shares: Decimal
    navps_prev: Decimal
    mgmt_rate: Decimal
    perf_rate: Decimal
    hwm: Decimal
    perf_balance_prev: Decimal


@dataclass(frozen=True)
class ClassNav:
    class_id: str
    shares: Decimal
    opening_capital: Decimal
    pnl: Decimal
    mgmt_fee: Decimal
    perf_fee_balance: Decimal
    perf_fee_accrual: Decimal  # balance - yesterday's balance (negative = a reversal)
    nav: Decimal
    nav_per_share: Decimal


def class_navs(
    fund_nav_prev: Decimal, pnl_before_class_fees: Decimal, classes: list[ClassState], days: int
) -> list[ClassNav]:
    capital = allocate(fund_nav_prev, [c.shares * c.navps_prev for c in classes])
    pnl = allocate(pnl_before_class_fees, capital)
    out = []
    for c, cap, p in zip(classes, capital, pnl, strict=True):
        fee = mgmt_fee(c.mgmt_rate, cap, days)
        before_perf = cap + p - fee
        navps_before = MONEY_CONTEXT.divide(before_perf, c.shares)  # unrounded
        balance = perf_fee_balance(c.perf_rate, navps_before, c.hwm, c.shares)
        accrual = balance - c.perf_balance_prev
        nav = before_perf - accrual
        out.append(
            ClassNav(
                c.class_id,
                c.shares,
                cap,
                p,
                fee,
                balance,
                accrual,
                nav,
                nav_per_share(nav, c.shares),
            )
        )
    return out


def daily_return(navps: Decimal, navps_prev: Decimal) -> Decimal:
    """NAV per share return (excludes subscriptions/redemptions), to 7 dp."""
    r = MONEY_CONTEXT.divide(navps, navps_prev) - 1
    return r.quantize(RETURN_PLACES, rounding=ROUND_HALF_UP)


def tolerance_flag(daily: Decimal) -> bool:
    return abs(daily) > TOLERANCE


# (status, action) -> new status. Only SIGNED_OFF rows are ever published (P14).
TRANSITIONS = {
    ("DRAFT", "REVIEW"): "REVIEWED",
    ("REVIEWED", "SIGN_OFF"): "SIGNED_OFF",
    ("REVIEWED", "REJECT"): "DRAFT",
    ("SIGNED_OFF", "RESTATE"): "RESTATED",
}


def next_status(status: str, action: str, maker: str | None, checker: str | None) -> str:
    """Four eyes: sign-off needs a checker who is not the maker."""
    if (status, action) not in TRANSITIONS:
        raise ValueError(f"cannot {action} a {status} NAV")
    if action == "REVIEW" and not maker:
        raise ValueError("a review needs a maker")
    if action == "SIGN_OFF" and (not checker or checker == maker):
        raise ValueError("sign-off needs a checker different from the maker")
    return TRANSITIONS[(status, action)]

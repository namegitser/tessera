"""P&L attribution with the residual as the control (P03 §9; blueprint §6.8, Domain 15.1).

Per position, in USD, with split-adjusted prior prices (X = USD per unit of local = 1 / rate):
  price      = Q_open (P_t - P_{t-1}) X_{t-1}
  fx         = Q_open P_t (X_t - X_{t-1})
  trading    = sum of today's trades q (P_t - p_trade) X_t
  commission = - today's commissions
plus fund-level income, financing, fees and corporate-action effects. Every component is computed
independently of the NAV lines; residual = NAV change - net subscriptions - explained. A missed
split, a dividend on the wrong date or a double accrual shows up as a residual.
"""

from dataclasses import dataclass, field
from decimal import Decimal

from spark_jobs.engines.core.fx import to_base
from spark_jobs.engines.core.money import book
from tessera_core.money import MONEY_CONTEXT

THRESHOLD_USD = Decimal(100)
THRESHOLD_FRACTION = Decimal("0.00001")  # 0.1 bp of NAV


@dataclass(frozen=True)
class Position:
    security_id: str
    q_open: Decimal  # after today's corporate actions (split-adjusted)
    p_prev: Decimal  # split-adjusted
    p_now: Decimal
    rate_prev: Decimal  # local per 1 USD (1 for USD)
    rate_now: Decimal
    trades: list[tuple[Decimal, Decimal]] = field(default_factory=list)  # (signed q, price)
    commission: Decimal = Decimal(0)  # local, today's trades
    book_id: str = ""


@dataclass(frozen=True)
class Line:
    book_id: str
    security_id: str | None  # None for fund-level components
    component: str
    amount: Decimal  # booked, USD


@dataclass(frozen=True)
class Attribution:
    lines: list[Line]
    explained: Decimal
    residual: Decimal


def position_lines(p: Position) -> list[Line]:
    ctx = MONEY_CONTEXT
    price = to_base(ctx.multiply(p.q_open, p.p_now - p.p_prev), p.rate_prev)
    value_now = ctx.multiply(p.q_open, p.p_now)
    fx = to_base(value_now, p.rate_now) - to_base(value_now, p.rate_prev)
    trading = sum(
        (to_base(ctx.multiply(q, p.p_now - px), p.rate_now) for q, px in p.trades), Decimal(0)
    )
    commission = -to_base(p.commission, p.rate_now)
    parts = {"price": price, "fx": fx, "trading": trading, "commission": commission}
    return [Line(p.book_id, p.security_id, k, book(v)) for k, v in parts.items() if book(v) != 0]


def attribute(
    positions: list[Position],
    fund_components: dict[str, Decimal],
    nav_now: Decimal,
    nav_prev: Decimal,
    net_subscriptions: Decimal,
) -> Attribution:
    lines = [line for p in positions for line in position_lines(p)]
    lines += [Line("", None, k, book(v)) for k, v in fund_components.items() if v != 0]
    explained = sum((line.amount for line in lines), Decimal(0))
    return Attribution(lines, explained, book(nav_now - nav_prev - net_subscriptions - explained))


def residual_flag(residual: Decimal, nav: Decimal) -> bool:
    """Flag the NAV when |residual| exceeds USD 100 or 0.1 bp of NAV, whichever is larger."""
    return abs(residual) > max(THRESHOLD_USD, MONEY_CONTEXT.multiply(abs(nav), THRESHOLD_FRACTION))

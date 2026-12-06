"""Spec for pricing, fees, NAV per class and attribution (P03 step 13). Written first.
Numbers: Part 22 and the two-class worked example of P03 §8; components of P03 §9."""

from datetime import date
from decimal import Decimal

import pytest

from spark_jobs.engines.core.attribution import Position, attribute, residual_flag
from spark_jobs.engines.core.fees import mgmt_fee, perf_fee_balance
from spark_jobs.engines.core.nav import ClassState, class_navs, daily_return, next_status
from spark_jobs.engines.core.pricing import Candidate, choose_price

D = Decimal
DAY1 = date(2026, 3, 16)


# ---- pricing hierarchy --------------------------------------------------------------------------


def test_pricing_hierarchy_falls_back_to_stale_and_flags() -> None:
    order = ["yfinance.us_eod", "stooq.us_eod"]
    today = [Candidate("stooq.us_eod", DAY1, D("115.00"))]
    older = [Candidate("yfinance.us_eod", date(2026, 3, 12), D("110.00"))]

    assert choose_price(today, DAY1, order) == (D("115.00"), "stooq.us_eod", "OK")  # secondary
    assert choose_price(older, DAY1, order) == (D("110.00"), "yfinance.us_eod", "STALE:4d")
    manual = [Candidate("MANUAL", DAY1, D("111.00"))]
    assert choose_price(manual, DAY1, order) == (D("111.00"), "MANUAL", "MANUAL")
    assert choose_price([], DAY1, order) == (None, None, "MISSING")


def test_invalid_prices_are_skipped() -> None:
    order = ["yfinance.us_eod", "stooq.us_eod"]
    candidates = [Candidate("yfinance.us_eod", DAY1, D(0)), Candidate("stooq.us_eod", DAY1, D(5))]

    assert choose_price(candidates, DAY1, order) == (D(5), "stooq.us_eod", "OK")


# ---- fees ---------------------------------------------------------------------------------------


def test_mgmt_fee_66_16() -> None:
    assert mgmt_fee(D("0.015"), D("1609809.52"), 1) == D("66.16")  # 365, not 360


def test_perf_fee_accrues_over_hwm_only() -> None:
    assert perf_fee_balance(D("0.20"), D("16.16575783"), D("16.1000"), D(60000)) == D("789.09")
    assert perf_fee_balance(D("0.20"), D("16.0500"), D("16.1000"), D(60000)) == D(0)


def test_perf_fee_reverses_but_not_below_zero() -> None:
    up = perf_fee_balance(D("0.20"), D("16.20"), D("16.10"), D(1000))
    down = perf_fee_balance(D("0.20"), D("16.15"), D("16.10"), D(1000))
    below = perf_fee_balance(D("0.20"), D("16.00"), D("16.10"), D(1000))

    assert (up, down, below) == (D("20.00"), D("10.00"), D(0))
    assert down - up == D("-10.00")  # the daily accrual reverses...
    assert below - down == D("-10.00")  # ...down to a zero balance, never negative


# ---- NAV per class ------------------------------------------------------------------------------


def _classes() -> list[ClassState]:
    return [
        ClassState("A", D(60000), D("16.0981"), D("0.015"), D("0.20"), D("16.1000"), D(0)),
        ClassState("I", D(40000), D("16.0981"), D("0.010"), D("0.15"), D("16.1000"), D(0)),
    ]


def test_two_class_worked_example() -> None:
    navs = class_navs(D("1609809.52"), D("6832.42"), _classes(), days=1)

    by = {n.class_id: n for n in navs}
    assert (by["A"].opening_capital, by["I"].opening_capital) == (D("965885.71"), D("643923.81"))
    assert (by["A"].pnl, by["I"].pnl) == (D("4099.45"), D("2732.97"))
    assert (by["A"].mgmt_fee, by["I"].mgmt_fee) == (D("39.69"), D("17.64"))
    assert (by["A"].perf_fee_balance, by["I"].perf_fee_balance) == (D("789.09"), D("395.87"))
    assert (by["A"].nav, by["I"].nav) == (D("969156.38"), D("646243.27"))
    assert (by["A"].nav_per_share, by["I"].nav_per_share) == (D("16.1526"), D("16.1561"))


def test_class_allocation_sums_to_fund() -> None:
    navs = class_navs(D("1609809.52"), D("6832.42"), _classes(), days=1)

    fees = sum((n.mgmt_fee + n.perf_fee_accrual for n in navs), D(0))
    assert sum((n.nav for n in navs), D(0)) == D("1609809.52") + D("6832.42") - fees
    assert sum((n.nav for n in navs), D(0)) == D("1615399.65")


def test_single_class_reproduces_part22() -> None:
    one = [ClassState("A", D(100000), D("16.0981"), D("0.015"), D(0), D("99"), D(0))]

    (nav,) = class_navs(D("1609809.52"), D("6832.42"), one, days=1)

    assert (nav.nav, nav.nav_per_share) == (D("1616575.78"), D("16.1658"))


def test_nav_per_share_4dp() -> None:
    (nav,) = class_navs(
        D("100.00"),
        D("0.01"),
        [ClassState("A", D(3), D("33.3333"), D(0), D(0), D(99), D(0))],
        days=1,
    )
    assert nav.nav_per_share == D("33.3367")  # 100.01 / 3 = 33.33666... -> HALF_UP


def test_tolerance_flags_over_2pct() -> None:
    assert daily_return(D("16.1658"), D("16.0981")) == D("0.0042055")  # 7 dp, HALF_UP
    assert abs(daily_return(D("16.50"), D("16.0981"))) > D("0.02")  # a 2.5% move is flagged


def test_nav_status_maker_not_checker() -> None:
    assert next_status("DRAFT", "REVIEW", maker="ana", checker=None) == "REVIEWED"
    assert next_status("REVIEWED", "SIGN_OFF", maker="ana", checker="raj") == "SIGNED_OFF"
    with pytest.raises(ValueError, match="checker"):
        next_status("REVIEWED", "SIGN_OFF", maker="ana", checker="ana")
    with pytest.raises(ValueError, match="cannot"):
        next_status("DRAFT", "SIGN_OFF", maker="ana", checker="raj")  # must be reviewed first


# ---- attribution --------------------------------------------------------------------------------


def _part22_positions() -> list[Position]:
    """Day 1 positions; B's prior price is split-adjusted (48.00 -> 24.00 for 1,000 shares)."""
    return [
        Position(
            "A",
            q_open=D(1000),
            p_prev=D(110),
            p_now=D(115),
            rate_prev=D(1),
            rate_now=D(1),
            trades=[(D(200), D(112))],
            commission=D(20),
        ),
        Position(
            "B", q_open=D(-1000), p_prev=D(24), p_now=D("23.50"), rate_prev=D(1), rate_now=D(1)
        ),
        Position(
            "C",
            q_open=D(2000),
            p_prev=D(1000),
            p_now=D(1010),
            rate_prev=D("84.00"),
            rate_now=D("84.50"),
        ),
    ]


def _income_and_costs() -> dict[str, Decimal]:
    return {"income": D("500.00") + D("156.94"), "financing": D("-0.33"), "fees": D("-66.16")}


def test_attribution_residual_zero_golden() -> None:
    result = attribute(
        _part22_positions(),
        _income_and_costs(),
        nav_now=D("1616575.78"),
        nav_prev=D("1609809.52"),
        net_subscriptions=D(0),
    )

    lines = {(r.security_id, r.component): r.amount for r in result.lines}
    assert lines[("A", "price")] == D("5000.00") and lines[("A", "trading")] == D("600.00")
    assert lines[("A", "commission")] == D("-20.00") and lines[("B", "price")] == D("500.00")
    assert (lines[("C", "price")], lines[("C", "fx")]) == (D("238.10"), D("-142.29"))
    assert result.explained == D("6766.26") and result.residual == D("0.00")
    assert residual_flag(result.residual, D("1616575.78")) is False


def test_attribution_flags_residual_over_100() -> None:
    """A missed split: B's prior price left at 48.00 for 1,000 shares -> a false 24,500 gain."""
    positions = _part22_positions()
    positions[1] = Position(
        "B", q_open=D(-1000), p_prev=D(48), p_now=D("23.50"), rate_prev=D(1), rate_now=D(1)
    )

    result = attribute(
        positions,
        _income_and_costs(),
        nav_now=D("1616575.78"),
        nav_prev=D("1609809.52"),
        net_subscriptions=D(0),
    )

    assert result.residual == D("-24000.00")
    assert residual_flag(result.residual, D("1616575.78")) is True


def test_subscriptions_are_not_pnl() -> None:
    result = attribute(
        _part22_positions(),
        _income_and_costs(),
        nav_now=D("2616575.78"),
        nav_prev=D("1609809.52"),
        net_subscriptions=D("1000000"),
    )

    assert result.residual == D("0.00")

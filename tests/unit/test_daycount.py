"""Loan interest arithmetic (P10 step 2; Domain Doc 10.3, 11.3, 22.2). Values from the phase doc."""

from datetime import date
from decimal import Decimal, localcontext

from hypothesis import given
from hypothesis import strategies as st

from tessera_core.credit.daycount import all_in_rate, interest, period_days, raw_interest

D = Decimal


def test_worked_example_a_rate_reset() -> None:
    days = period_days(date(2026, 3, 16), date(2026, 6, 15))  # end date exclusive
    assert days == 91
    assert interest(D("500000.00"), D("0.1130"), days) == D("14281.94")
    assert interest(D("500000.00"), D("0.1130"), days, "ACT/365") == D("14086.30")
    assert interest(D("500000.00"), D("0.1130"), 1) == D("156.94")  # the daily accrual


def test_rounding_happens_once() -> None:
    """156.94 x 91 = 14,281.54: rounding the daily accrual first invents a 40-cent break."""
    assert D("156.94") * 91 == D("14281.54")
    assert interest(D("500000.00"), D("0.1130"), 91) - D("156.94") * 91 == D("0.40")


def test_worked_example_b_wrong_arithmetic() -> None:
    assert interest(D("2000000.00"), D("0.1080"), 91) == D("54600.00")
    assert interest(D("2000000.00"), D("0.1080"), 92) == D("55200.00")  # the agent bank's 92 days
    assert interest(D("2000000.00"), D("0.1080"), 91, "ACT/365") == D("53852.05")


def test_worked_example_d_pik_and_floor() -> None:
    assert interest(D("500000.00"), D("0.02"), 91) == D("2527.78")
    assert all_in_rate(D("0.0080"), D("0.0600"), floor=D("0.0100")) == D("0.0700")  # floor binds
    assert all_in_rate(D("0.0530"), D("0.0600"), floor=D("0.0100")) == D("0.1130")


money = st.decimals(
    min_value=1, max_value=10_000_000, places=2, allow_nan=False, allow_infinity=False
)
rate = st.decimals(min_value=D("0.0001"), max_value=D("0.30"), places=4)


@given(p=money, r=rate, d=st.integers(1, 400), k=st.integers(1, 5))
def test_unrounded_interest_is_linear_in_principal_and_days(
    p: Decimal, r: Decimal, d: int, k: int
) -> None:
    """Linear up to the 50th significant digit: finite-precision division is exact only to there."""
    with localcontext() as ctx:
        ctx.prec = 60
        base = raw_interest(p, r, d) * k
        tolerance = base * Decimal("1e-40")
        assert abs(raw_interest(p * k, r, d) - base) <= tolerance
        assert abs(raw_interest(p, r, d * k) - base) <= tolerance

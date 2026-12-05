"""The rounding policy (ADR 0007): HALF_UP ties away from zero, once, at booking points."""

from decimal import Decimal

import pytest
from hypothesis import given
from hypothesis import strategies as st

from spark_jobs.engines.core.money import D, allocate, book, nav_per_share


def test_float_rejected() -> None:
    with pytest.raises(TypeError):
        D(0.1)  # type: ignore[arg-type]


def test_half_up_ties() -> None:
    assert book(D("0.125")) == D("0.13")
    assert book(D("-0.125")) == D("-0.13")  # away from zero, not towards +infinity
    assert book(D("0.135")) == D("0.14")  # HALF_EVEN would give 0.14 here and 0.12 above


def test_nav_per_share_4dp_part22() -> None:
    assert nav_per_share(D("1616575.78"), D("100000")) == D("16.1658")


def test_allocation_last_takes_remainder() -> None:
    parts = allocate(D("100.00"), [D(1), D(1), D(1)])

    assert parts == [D("33.33"), D("33.33"), D("33.34")]


@given(
    st.decimals(min_value=0, max_value=10**9, places=2, allow_nan=False, allow_infinity=False),
    st.lists(st.integers(min_value=1, max_value=10**6), min_size=1, max_size=5),
)
def test_allocation_always_sums_to_total(total: Decimal, weights: list[int]) -> None:
    assert sum(allocate(total, [Decimal(w) for w in weights])) == total

"""Spec for tessera_core.money: exact money arithmetic (blueprint §1.4, P00 deep dive §6)."""

import random
from decimal import Decimal, localcontext

import pytest
from hypothesis import given
from hypothesis import strategies as st

from tessera_core.money import MONEY_CONTEXT, round_money, to_money


def test_rejects_float() -> None:
    with pytest.raises(TypeError):
        to_money(0.1)  # type: ignore[arg-type]  # the point: floats must fail at runtime too
    assert to_money("0.1") == Decimal("0.1")


def test_rejects_bool() -> None:
    # bool is a subclass of int in Python; True must not silently become 1.00
    with pytest.raises(TypeError):
        to_money(True)


def test_round_once_half_up() -> None:
    assert round_money(Decimal("2.675")) == Decimal("2.68")
    # Domain Doc Part 22: management fee 1.5% x 1,609,809.52 / 365 = 66.156555... -> 66.16
    assert round_money(Decimal("66.15655561643835")) == Decimal("66.16")
    assert round_money(Decimal("16.16575783"), places=4) == Decimal("16.1658")


# Amounts below 10^20 with at most 10 decimal places: the DECIMAL(38,10) money convention.
amounts = st.decimals(
    min_value=Decimal("-1e20"),
    max_value=Decimal("1e20"),
    places=10,
    allow_nan=False,
    allow_infinity=False,
)


@given(st.lists(amounts, max_size=100), st.randoms())
def test_sum_order_independent(xs: list[Decimal], rnd: random.Random) -> None:
    shuffled = xs[:]
    rnd.shuffle(shuffled)
    with localcontext(MONEY_CONTEXT):
        assert sum(xs, Decimal(0)) == sum(reversed(xs), Decimal(0)) == sum(shuffled, Decimal(0))

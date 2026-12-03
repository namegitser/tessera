"""Spec for the path builder's pure helpers (P01 step 14, deep dive §8). Written first."""

import math
from datetime import date
from decimal import Decimal

from tick_replayer.build_path import SIGMA_FLOOR, path_seed, sigma_from_closes


def test_sigma_is_the_sample_stdev_of_log_returns() -> None:
    closes = [Decimal("100"), Decimal("102"), Decimal("99"), Decimal("101")]
    returns = [math.log(102 / 100), math.log(99 / 102), math.log(101 / 99)]
    mean = sum(returns) / 3
    expected = math.sqrt(sum((r - mean) ** 2 for r in returns) / 2)
    assert math.isclose(sigma_from_closes(closes), expected)


def test_a_quiet_stock_still_moves() -> None:
    assert sigma_from_closes([Decimal("50.00")] * 21) == SIGMA_FLOOR


def test_path_seed_is_stable_and_specific() -> None:
    a = path_seed(20260316, date(2026, 3, 16), "00000000-0000-5000-8000-0000000000a1")
    assert a == path_seed(20260316, date(2026, 3, 16), "00000000-0000-5000-8000-0000000000a1")
    assert a != path_seed(20260316, date(2026, 3, 17), "00000000-0000-5000-8000-0000000000a1")
    assert a != path_seed(20260316, date(2026, 3, 16), "00000000-0000-5000-8000-0000000000a2")
    assert 0 <= a < 2**64  # numpy seeds must be non-negative

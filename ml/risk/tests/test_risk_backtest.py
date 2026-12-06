"""VaR backtests (P07 step 6; deep dive §5): Kupiec POF, Christoffersen independence and
conditional coverage, Basel traffic light. Expected values from the phase doc's tables."""

import pytest
from hypothesis import given
from hypothesis import strategies as st

from tessera_risk.backtest import (
    christoffersen_ind,
    conditional_coverage,
    exceptions,
    kupiec_pof,
    traffic_light,
)


def _series(days: list[int], n: int = 250) -> list[int]:
    """Exception indicators for days numbered 1..n."""
    return [1 if t in days else 0 for t in range(1, n + 1)]


def test_kupiec_table() -> None:
    for x, lr, p in [(0, 5.025, 0.025), (6, 3.555, 0.059), (7, 5.497, 0.019), (5, 1.957, 0.162)]:
        got_lr, got_p = kupiec_pof(x, 250)
        assert got_lr == pytest.approx(lr, abs=5e-4)
        assert got_p == pytest.approx(p, abs=5e-4)


def test_christoffersen_clustered() -> None:
    lr1, p1 = christoffersen_ind(_series([30, 80, 130, 180, 230]))
    assert lr1 == pytest.approx(0.205, abs=5e-4) and p1 == pytest.approx(0.651, abs=5e-4)
    lr2, p2 = christoffersen_ind(_series([120, 121, 122, 200, 201]))
    assert lr2 == pytest.approx(19.05, abs=5e-3) and p2 < 0.0001
    cc1, cc_p1 = conditional_coverage(_series([30, 80, 130, 180, 230]))
    assert cc1 == pytest.approx(2.162, abs=5e-3) and cc_p1 == pytest.approx(0.339, abs=5e-3)
    cc2, cc_p2 = conditional_coverage(_series([120, 121, 122, 200, 201]))
    assert cc2 == pytest.approx(21.01, abs=5e-3) and cc_p2 < 0.0001


def test_traffic_light_zones() -> None:
    assert [traffic_light(x) for x in (0, 4, 5, 9, 10, 25)] == [
        "GREEN",
        "GREEN",
        "AMBER",
        "AMBER",
        "RED",
        "RED",
    ]


def test_exception_means_loss_beyond_yesterdays_var() -> None:
    # VaR is a positive loss; P&L keeps its sign (pitfall 4).
    assert exceptions(pnl=[-120.0, -80.0, 50.0], var_prev=[100.0, 100.0, 100.0]) == [1, 0, 0]


@given(x=st.integers(min_value=0, max_value=250))
def test_kupiec_is_non_negative_with_minimum_at_pt(x: int) -> None:
    lr, _ = kupiec_pof(x, 250)
    assert lr >= -1e-12
    # pT = 2.5 is not an integer: the smallest LR over integers is at x = 2 or 3.
    assert lr >= min(kupiec_pof(2, 250)[0], kupiec_pof(3, 250)[0]) - 1e-12

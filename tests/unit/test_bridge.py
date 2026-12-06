"""Spec for the Brownian bridge (P01 step 12, deep dive §8). Written before the code."""

import math
import statistics
from decimal import Decimal

from tick_replayer.bridge import bridge_path

PREV, CLOSE, TICK = Decimal("110.00"), Decimal("115.00"), Decimal("0.01")


def test_endpoints_are_the_exact_vendor_closes() -> None:
    # exp(ln(115)) in float64 is not exactly 115; the endpoints must still be the vendor decimals.
    path = bridge_path(PREV, CLOSE, 0.02, 390, TICK, seed=1)
    assert len(path) == 391
    assert str(path[0]) == "110.00"
    assert str(path[-1]) == "115.00"


def test_every_point_is_a_decimal_on_the_tick_grid() -> None:
    tick = Decimal("0.05")
    path = bridge_path(Decimal("2450.35"), Decimal("2461.80"), 0.02, 390, tick, seed=3)
    assert all(isinstance(p, Decimal) for p in path)
    assert all(p % tick == 0 for p in path)


def test_same_seed_same_path_different_seed_different_path() -> None:
    assert bridge_path(PREV, CLOSE, 0.02, 390, TICK, seed=7) == bridge_path(
        PREV, CLOSE, 0.02, 390, TICK, seed=7
    )
    assert bridge_path(PREV, CLOSE, 0.02, 390, TICK, seed=7) != bridge_path(
        PREV, CLOSE, 0.02, 390, TICK, seed=8
    )


def test_mid_session_variance_is_sigma_squared_over_four() -> None:
    # Var[X(t)] = sigma^2 * t (T - t) / T; at t = T/2 with T = 1 that is sigma^2 / 4.
    # 4,000 paths: the sample variance's relative standard error is sqrt(2/4000) ~ 2.2%,
    # so +/-10% is about 4.5 standard errors (a false failure is practically impossible).
    sigma, n_steps = 0.02, 10  # 10 steps: index 5 is exactly mid-session
    mids = [
        math.log(float(bridge_path(PREV, CLOSE, sigma, n_steps, TICK, seed=s)[n_steps // 2]))
        for s in range(4000)
    ]
    expected = sigma**2 / 4
    assert abs(statistics.variance(mids) - expected) / expected < 0.10


# ---- P04 step 2: Hypothesis property ------------------------------------------------------------
from hypothesis import given, settings  # noqa: E402
from hypothesis import strategies as st  # noqa: E402


@settings(max_examples=60, deadline=None)
@given(
    st.integers(500, 500_000),  # prev close in cents
    st.integers(500, 500_000),  # close in cents
    st.floats(min_value=0.005, max_value=0.08),  # daily sigma
    st.integers(0, 2**31),
)
def test_path_starts_near_the_previous_close_and_ends_at_the_close(
    prev: int, close: int, sigma: float, seed: int
) -> None:
    import math
    from decimal import Decimal

    from tick_replayer.bridge import bridge_path

    p0, p1 = Decimal(prev) / 100, Decimal(close) / 100
    path = bridge_path(p0, p1, sigma, 780, Decimal("0.01"), seed)

    assert path[0] == p0 and path[-1] == p1  # exact endpoints
    first_move = abs(math.log(float(path[1])) - math.log(float(p0)))
    assert first_move <= 5 * sigma + 0.01  # within 5 sigma (plus one tick of grid rounding)

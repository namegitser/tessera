"""Phase 01 acceptance spec: the tick replayer's Brownian bridge (blueprint §3.3, P01 deep dive).

Written in Phase 00, before the code exists. strict=True: the moment the implementation makes
a test pass, the unexpected pass fails CI, forcing the marker to be removed.
"""

from decimal import Decimal

import pytest

pytestmark = pytest.mark.xfail(strict=True, reason="spec for Phase 01: tick replayer bridge")

PREV, CLOSE, TICK = Decimal("110.00"), Decimal("115.00"), Decimal("0.01")


def _path(seed: int) -> list[Decimal]:
    from tick_replayer.bridge import bridge_path  # type: ignore[import-not-found]

    path: list[Decimal] = bridge_path(PREV, CLOSE, 0.02, 390, TICK, seed)
    return path


def test_endpoints_are_the_exact_vendor_closes() -> None:
    path = _path(seed=7)
    assert len(path) == 391
    assert str(path[0]) == "110.00" and str(path[-1]) == "115.00"  # exact, not 114.99


def test_every_point_is_on_the_tick_grid() -> None:
    assert all(isinstance(p, Decimal) and p % TICK == 0 for p in _path(seed=7))


def test_same_seed_same_path_different_seed_different_path() -> None:
    assert _path(seed=7) == _path(seed=7)
    assert _path(seed=7) != _path(seed=8)

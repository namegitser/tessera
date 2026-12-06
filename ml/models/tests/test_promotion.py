"""Champion-challenger promotion statistics (P09 step 15; deep dive §9). Numbers from the doc."""

import numpy as np
import pytest

from tessera_models.common.promotion import bootstrap_macro_f1_diff, decide, mcnemar


def test_mcnemar_worked_examples() -> None:
    r = mcnemar(b=18, c=36)
    assert round(r.statistic, 3) == 5.352 and r.significant and r.method == "chi2"
    assert r.p_value == pytest.approx(0.021, abs=0.001)
    r = mcnemar(b=20, c=30)
    assert round(r.statistic, 2) == 1.62 and not r.significant
    assert r.p_value == pytest.approx(0.20, abs=0.01)


def test_small_samples_use_the_exact_binomial() -> None:
    r = mcnemar(b=2, c=12)  # b + c < 25
    assert r.method == "exact" and r.significant
    assert r.p_value == pytest.approx(
        2 * sum(__import__("math").comb(14, k) for k in range(3)) / 2**14
    )


def test_decision_needs_500_cases_significance_and_no_class_drop() -> None:
    rng = np.random.default_rng(0)
    y = rng.integers(0, 3, 600)
    champ = np.where(rng.random(600) < 0.85, y, (y + 1) % 3)
    chall = np.where(rng.random(600) < 0.95, y, (y + 1) % 3)
    ok = decide(y, champ, chall, n_classes=3, p99_ms=12.0, slo_ms=50.0)
    assert ok.promote, ok.reasons
    lo, hi = bootstrap_macro_f1_diff(y, champ, chall, 3, n_boot=300, seed=1)
    assert 0 < lo < hi  # challenger better with confidence
    few = decide(y[:100], champ[:100], chall[:100], n_classes=3, p99_ms=12.0, slo_ms=50.0)
    assert not few.promote and any("500" in r for r in few.reasons)
    slow = decide(y, champ, chall, n_classes=3, p99_ms=80.0, slo_ms=50.0)
    assert not slow.promote and any("p99" in r for r in slow.reasons)


def test_no_labelled_pairs_keeps_the_champion() -> None:
    empty = np.array([], dtype=int)
    d = decide(empty, empty, empty, n_classes=3, p99_ms=1.0, slo_ms=50.0)
    assert not d.promote and d.reasons == ["0 labelled pairs: needs at least 500"]

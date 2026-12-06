"""Covariance estimators (phase doc deep dive §3) and the Decimal → float64 boundary (§2)."""

from decimal import Decimal

import numpy as np
from hypothesis import given, settings
from hypothesis import strategies as st
from sklearn.covariance import ledoit_wolf_shrinkage

from tessera_risk.covariance import MIN_SHRINKAGE, ewma_cov, ewma_vol, hybrid_cov, sample_cov
from tessera_risk.data import returns_matrix, short_history, to_float_vector


def factor_panel(t: int, n: int, seed: int = 11) -> np.ndarray:
    """T×N returns with one market factor + noise: realistic correlation, known structure."""
    rng = np.random.default_rng(seed)
    market = rng.normal(0.0, 0.01, size=(t, 1))
    beta = rng.uniform(0.5, 1.5, size=(1, n))
    return np.asarray(market @ beta + rng.normal(0.0, 0.015, size=(t, n)))


def test_ewma_vol_reacts_to_the_last_shock() -> None:
    returns = np.full((60, 1), 0.01)
    shocked = returns.copy()
    shocked[-1, 0] = -0.05
    assert ewma_vol(shocked)[0] > ewma_vol(returns)[0] * 1.1


def test_ewma_cov_diagonal_matches_ewma_vol() -> None:
    returns = factor_panel(200, 5)
    assert np.allclose(np.sqrt(np.diag(ewma_cov(returns))), ewma_vol(returns))


def test_hybrid_has_ewma_vols_and_is_much_better_conditioned_than_sample() -> None:
    # Step 5 verify, on a synthetic 500 × 150 panel until the real 3-year panel exists.
    returns = factor_panel(500, 150)
    hybrid = hybrid_cov(returns)
    assert np.allclose(np.sqrt(np.diag(hybrid)), ewma_vol(returns))
    assert np.linalg.cond(hybrid) < np.linalg.cond(ewma_cov(returns)) / 100
    np.linalg.cholesky(hybrid)
    z = (returns - returns.mean(axis=0)) / returns.std(axis=0, ddof=1)
    assert ledoit_wolf_shrinkage(z) > MIN_SHRINKAGE  # the floor does not bind on a real-sized panel


@settings(max_examples=30, deadline=None)
@given(t=st.integers(min_value=2, max_value=40), n=st.integers(min_value=1, max_value=60))
def test_hybrid_is_symmetric_positive_definite_for_any_shape(t: int, n: int) -> None:
    returns = factor_panel(t, n, seed=t * 1000 + n)
    cov = hybrid_cov(returns)
    assert np.allclose(cov, cov.T)
    np.linalg.cholesky(cov)


def test_sample_cov_is_singular_when_history_is_short() -> None:
    assert np.linalg.matrix_rank(sample_cov(factor_panel(30, 50))) <= 29


def test_to_float_vector_is_the_one_decimal_to_float_boundary() -> None:
    v = to_float_vector([Decimal("138000.00"), Decimal("-23500.00"), None])
    assert v.dtype == np.float64
    assert v.tolist() == [138000.0, -23500.0, 0.0]  # an unvalued position contributes nothing


def test_returns_matrix_pivots_rows_and_fills_gaps_with_nan() -> None:
    rows = [
        ("2026-03-16", "A", 0.01),
        ("2026-03-17", "A", -0.02),
        ("2026-03-17", "B", 0.03),
    ]
    dates, ids, matrix = returns_matrix(rows)
    assert dates == ["2026-03-16", "2026-03-17"] and ids == ["A", "B"]
    assert matrix[0, 0] == 0.01 and np.isnan(matrix[0, 1]) and matrix[1, 1] == 0.03


def test_short_history_lists_securities_that_need_a_proxy() -> None:
    assert short_history({"A": 756, "B": 120, "C": 499}, min_days=500) == ["B", "C"]

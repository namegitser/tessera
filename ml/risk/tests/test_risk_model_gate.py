"""The CI model gate (P07 steps 8–9; blueprint §13.1). It runs with the normal pytest suite, so a
pull request that weakens the risk model goes red in CI."""

import functools

import numpy as np

from gate.var_backtest_gate import run_gate
from tessera_risk.covariance import Matrix, hybrid_cov, sample_cov


def test_official_hybrid_model_passes() -> None:
    result = run_gate()
    assert result.passed, result
    assert "RED" not in result.zones


def test_raw_sample_covariance_is_blocked() -> None:
    result = run_gate(sample_cov)  # 500-day sample: slow to react to volatility clusters
    assert not result.passed
    assert "RED" in result.zones


def test_lambda_0_5_is_blocked() -> None:
    result = run_gate(functools.partial(hybrid_cov, lam=0.5))  # 3-day memory: noisy vols
    assert not result.passed


def test_var_scaled_by_half_turns_red() -> None:
    def half_var(returns: Matrix) -> Matrix:
        return np.asarray(hybrid_cov(returns) * 0.25)  # σ_p, hence VaR, halved

    result = run_gate(half_var)
    assert not result.passed
    assert "RED" in result.zones

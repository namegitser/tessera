"""Covariance estimators (phase doc deep dive §3; blueprint §8.1 "EWMA and Ledoit–Wolf").

All inputs are T×N daily return matrices, oldest day first, float64 (ADR 0018).

- sample: unbiased, but with N names it has N(N+1)/2 parameters and rank ≤ T − 1, so it is
  singular when T ≤ N and its small eigenvalues are biased low (Marchenko–Pastur).
- EWMA (RiskMetrics, λ = 0.94): reacts within days; half-life 11.2 days, effective sample
  (1 + λ)/(1 − λ) ≈ 32 observations, so on its own it is even more rank-deficient.
- Ledoit–Wolf: δ·μI + (1 − δ)·S with a data-driven δ; positive definite whenever δ > 0.
- Hybrid (Tessera's choice, design addition): EWMA volatilities × Ledoit–Wolf correlation,
  Σ = D·R_LW·D with D = diag(σ_EWMA). Volatility reacts; the correlation structure stays stable.
"""

import numpy as np
from numpy.typing import NDArray
from sklearn.covariance import empirical_covariance, ledoit_wolf_shrinkage

Matrix = NDArray[np.float64]
LAMBDA = 0.94  # RiskMetrics daily decay
SEED_DAYS = 30  # the recursion starts from the plain variance of the first 30 days
# Floor on the Ledoit–Wolf intensity (design addition). With T = 2 the two centred observations
# are mirror images, the estimated noise is 0 and δ* = 0, so the result would be singular. On a
# real 500-day panel δ* is far above 1%, so the floor never binds there.
MIN_SHRINKAGE = 0.01


def ewma_variance_update(prev_var: float, r: float, lam: float = LAMBDA) -> float:
    """One step of σ²_t = λ σ²_{t−1} + (1 − λ) r²_{t−1}."""
    return lam * prev_var + (1.0 - lam) * r * r


def sample_cov(returns: Matrix) -> Matrix:
    """S = 1/(T−1) Σ (r_t − r̄)(r_t − r̄)ᵀ, as an N×N matrix (also when N = 1)."""
    return np.atleast_2d(np.cov(returns, rowvar=False))


def ewma_vol(returns: Matrix, lam: float = LAMBDA) -> NDArray[np.float64]:
    """σ per name for tomorrow: seeded with the first 30 days, then the EWMA recursion."""
    var = returns[:SEED_DAYS].var(axis=0)
    for r in returns[SEED_DAYS:]:
        var = lam * var + (1.0 - lam) * r * r  # ewma_variance_update, for every name at once
    return np.asarray(np.sqrt(var))


def ewma_cov(returns: Matrix, lam: float = LAMBDA) -> Matrix:
    """Σ_t = λ Σ_{t−1} + (1 − λ) r rᵀ, seeded like ewma_vol (so its diagonal equals ewma_vol²)."""
    cov = np.atleast_2d(np.cov(returns[:SEED_DAYS], rowvar=False, ddof=0))
    for r in returns[SEED_DAYS:]:
        cov = lam * cov + (1.0 - lam) * np.outer(r, r)
    return cov


def ledoit_wolf_cov(returns: Matrix, min_shrinkage: float = MIN_SHRINKAGE) -> Matrix:
    """(1 − δ)·S + δ·μI with μ = tr(S)/N and δ = max(δ*, floor); δ* from sklearn (Ledoit–Wolf
    2004). S is the 1/T empirical covariance, as in sklearn's LedoitWolf estimator."""
    s = np.atleast_2d(empirical_covariance(returns))
    delta = max(float(ledoit_wolf_shrinkage(returns)), min_shrinkage)
    mu = float(np.trace(s)) / s.shape[0]
    return np.asarray((1.0 - delta) * s + delta * mu * np.eye(s.shape[0]))


def hybrid_cov(returns: Matrix, lam: float = LAMBDA) -> Matrix:
    """EWMA volatilities × Ledoit–Wolf correlation of the standardised returns."""
    sigma = ewma_vol(returns, lam)
    z = (returns - returns.mean(axis=0)) / returns.std(axis=0, ddof=1)
    shrunk = ledoit_wolf_cov(z)
    d = np.sqrt(np.diag(shrunk))
    correlation = shrunk / np.outer(d, d)
    return np.asarray(correlation * np.outer(sigma, sigma))

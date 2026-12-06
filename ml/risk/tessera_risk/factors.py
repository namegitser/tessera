"""Factor models (phase doc deep dive §6; blueprint §8.1).

- `cross_section`: one day's weighted least squares of returns on exposures (style z-scores,
  sector and country dummies). Weights √cap so small, noisy names count less. Sector dummies sum
  to a column of ones, so the caller must not add an intercept as well (Tessera drops the
  intercept: sector factors absorb the market).
- `pca_factors`: eigendecomposition of a correlation matrix; λ_k / N is the share of variance a
  component explains. PC1 is "the market"; its sign is fixed so its loadings sum to > 0.
"""

import numpy as np
from numpy.typing import NDArray

Matrix = NDArray[np.float64]
Vector = NDArray[np.float64]


def cross_section(r: Vector, x: Matrix, weights: Vector) -> tuple[Vector, Vector, float]:
    """(factor returns (K,), residuals (N,), weighted R²) of r ≈ X f by WLS."""
    root = np.sqrt(weights)
    f, *_ = np.linalg.lstsq(x * root[:, None], r * root, rcond=None)
    resid = r - x @ f
    mean = np.average(r, weights=weights)
    total = float(np.sum(weights * (r - mean) ** 2))
    r2 = 1.0 - float(np.sum(weights * resid**2)) / total if total > 0 else 0.0
    return np.asarray(f), np.asarray(resid), r2


def pca_factors(corr: Matrix, k: int) -> tuple[Vector, Matrix, Vector]:
    """(explained share (k,), loadings N×k, eigenvalues (k,)), largest first."""
    values, vectors = np.linalg.eigh(corr)  # ascending
    order = np.argsort(values)[::-1][:k]
    top, loadings = values[order], vectors[:, order]
    if loadings[:, 0].sum() < 0:
        loadings[:, 0] = -loadings[:, 0]
    return np.asarray(top / values.sum()), np.asarray(loadings), np.asarray(top)

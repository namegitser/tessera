"""Value at Risk and Expected Shortfall (phase doc deep dive §4; blueprint §8.1).

Conventions (pitfall 4): positions w are signed USD market values (shorts negative); VaR and ES
are returned as POSITIVE losses. Mean daily return is assumed zero (conservative over one day).

Session 1: parametric (variance–covariance). Historical and Monte Carlo follow in session 2.
"""

import numpy as np
from numpy.typing import NDArray
from scipy.stats import norm

Vector = NDArray[np.float64]
Matrix = NDArray[np.float64]
VAR_CONFIDENCE = 0.99
ES_CONFIDENCE = 0.975


def portfolio_sigma(w: Vector, cov: Matrix) -> float:
    """Dollar volatility σ_p = √(wᵀ Σ w)."""
    return float(np.sqrt(w @ cov @ w))


def parametric_var_es(
    w: Vector,
    cov: Matrix,
    alpha: float = VAR_CONFIDENCE,
    alpha_es: float = ES_CONFIDENCE,
    z: float | None = None,
) -> tuple[float, float, float]:
    """(VaR_α, ES_α_es, σ_p): VaR = z_α σ_p and ES = σ_p φ(z_es) / (1 − α_es).

    `z` overrides the exact quantile norm.ppf(α) only to reproduce a document that rounded it
    (the Domain Doc's 2.326); production always uses the exact value.
    """
    sigma_p = portfolio_sigma(w, cov)
    z_var = float(norm.ppf(alpha)) if z is None else z
    z_es = float(norm.ppf(alpha_es))
    es = sigma_p * float(norm.pdf(z_es)) / (1.0 - alpha_es)
    return z_var * sigma_p, es, sigma_p

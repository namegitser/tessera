"""Risk decomposition (phase doc deep dive §7; blueprint §8.1 "MCR", "factor versus specific").

Euler: σ_p is homogeneous of degree 1, so Σ w_i ∂σ_p/∂w_i = σ_p exactly. MCR_i = (Σw)_i / σ_p,
CR_i = w_i MCR_i (sums to σ_p), component VaR = z CR_i. A negative CR is a hedge. CR is a local,
linear attribution: removing a position changes risk by the INCREMENTAL amount, which differs.
"""

from dataclasses import dataclass

import numpy as np
from numpy.typing import NDArray

Matrix = NDArray[np.float64]
Vector = NDArray[np.float64]


def euler(w: Vector, cov: Matrix, z: float) -> tuple[Vector, Vector, Vector]:
    """(MCR, CR, component VaR) per position."""
    sw = cov @ w
    sigma_p = float(np.sqrt(w @ sw))
    mcr = sw / sigma_p
    cr = w * mcr
    return np.asarray(mcr), np.asarray(cr), np.asarray(z * cr)


@dataclass(frozen=True)
class FactorRisk:
    exposures: Vector  # e = Xᵀw, USD per factor
    factor_sigma: float
    specific_sigma: float
    total_sigma: float
    factor_contrib: Vector  # e_k (F e)_k / σ_p per factor
    specific_contrib: float  # wᵀDw / σ_p

    @property
    def factor_share(self) -> float:
        return self.factor_sigma**2 / self.total_sigma**2


def factor_risk(w: Vector, x: Matrix, f_cov: Matrix, specific_var: Vector) -> FactorRisk:
    """Σ = X F Xᵀ + D: split σ_p into factor and specific parts (they add in variance)."""
    e = x.T @ w
    fe = f_cov @ e
    factor_var = float(e @ fe)
    spec_var = float(np.sum(w * w * specific_var))
    total = float(np.sqrt(factor_var + spec_var))
    return FactorRisk(
        np.asarray(e), float(np.sqrt(factor_var)), float(np.sqrt(spec_var)), total,
        np.asarray(e * fe / total), spec_var / total,
    )  # fmt: skip

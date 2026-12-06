"""Value at Risk and Expected Shortfall (phase doc deep dive §4; blueprint §8.1).

Conventions (pitfall 4): positions w are signed USD market values (shorts negative); VaR and ES
are returned as POSITIVE losses. Mean daily return is assumed zero (conservative over one day).

Quantile rule (pitfall 3), the same for historical and Monte Carlo: VaR is the k-th worst loss
with k = ceil(n(1 − α)); ES at α_es averages the worst m = n(1 − α_es) losses, the last one
fractionally (500 days: VaR = 5th worst, ES = 12 worst + ½ of the 13th, over 12.5).

Monte Carlo seeds come from the business date and book (`seed_for`), so a re-run of node 11 gives
the same numbers (idempotency) while different books and days get independent draws.
"""

import hashlib
import math
from datetime import date

import numpy as np
from numpy.typing import NDArray
from scipy.stats import norm, t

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


def var_es_from_pnl(
    pnl: Vector, alpha: float = VAR_CONFIDENCE, alpha_es: float = ES_CONFIDENCE
) -> tuple[float, float]:
    """(VaR, ES) as positive losses from n scenario P&Ls, by the quantile rule above."""
    losses = np.sort(-pnl)[::-1]  # worst first
    n = len(losses)
    k = math.ceil(round(n * (1 - alpha), 9))  # round(): 500 × 0.01 must be 5, not 5.000000001
    m = n * (1 - alpha_es)
    j = math.floor(round(m, 9))
    tail = losses[:j].sum() + ((m - j) * losses[j] if j < n else 0.0)
    return float(losses[k - 1]), float(tail / m)


def historical_var_es(
    w: Vector, returns: Matrix, alpha: float = VAR_CONFIDENCE, alpha_es: float = ES_CONFIDENCE
) -> tuple[float, float]:
    """Today's positions revalued with each historical day's returns (T×N, e.g. 500 days)."""
    return var_es_from_pnl(returns @ w, alpha, alpha_es)


def seed_for(d: date, book_id: str) -> int:
    """Deterministic Monte Carlo seed: first 8 hex digits of sha256("<date>|<book>")."""
    return int(hashlib.sha256(f"{d.isoformat()}|{book_id}".encode()).hexdigest()[:8], 16)


def mc_normal(
    w: Vector,
    cov: Matrix,
    n: int = 10_000,
    seed: int = 0,
    alpha: float = VAR_CONFIDENCE,
    alpha_es: float = ES_CONFIDENCE,
) -> tuple[float, float]:
    """Multivariate normal scenarios N(0, Σ): checks the simulator against the parametric VaR."""
    rng = np.random.default_rng(seed)
    z = rng.standard_normal((n, len(w))) @ np.linalg.cholesky(cov).T
    return var_es_from_pnl(z @ w, alpha, alpha_es)


def mc_student_t(
    w: Vector,
    cov: Matrix,
    n: int = 10_000,
    nu: float = 5.0,
    seed: int = 0,
    alpha: float = VAR_CONFIDENCE,
    alpha_es: float = ES_CONFIDENCE,
) -> tuple[float, float]:
    """Multivariate Student-t with covariance Σ: Z ~ N(0, Σ), W ~ χ²_ν/ν shared by every asset in
    a scenario (tail dependence), X = Z/√W scaled by √((ν−2)/ν). Σ must be positive definite
    (hybrid or Ledoit–Wolf, never the raw sample matrix)."""
    rng = np.random.default_rng(seed)
    z = rng.standard_normal((n, len(w))) @ np.linalg.cholesky(cov).T
    mix = rng.chisquare(nu, size=(n, 1)) / nu
    x = z / np.sqrt(mix) * math.sqrt((nu - 2) / nu)
    return var_es_from_pnl(x @ w, alpha, alpha_es)


def mc_fhs(
    w: Vector,
    returns: Matrix,
    sig_hist: Matrix,
    sig_today: Vector,
    n: int = 10_000,
    seed: int = 0,
    alpha: float = VAR_CONFIDENCE,
    alpha_es: float = ES_CONFIDENCE,
) -> tuple[float, float]:
    """Filtered historical simulation: standardise each day by its own EWMA vol, bootstrap whole
    days (keeps the cross-section's dependence), rescale by today's vol."""
    rng = np.random.default_rng(seed)
    rows = rng.integers(0, len(returns), size=n)
    x = (returns / sig_hist)[rows] * sig_today
    return var_es_from_pnl(x @ w, alpha, alpha_es)


def t_multipliers(nu: float) -> tuple[float, float, float]:
    """Variance-matched Student-t multipliers of σ_p: (VaR 95%, VaR 99%, ES 97.5%)."""
    scale = math.sqrt((nu - 2) / nu)
    q = float(t.ppf(ES_CONFIDENCE, nu))
    es = float(t.pdf(q, nu)) / (1 - ES_CONFIDENCE) * (nu + q * q) / (nu - 1) * scale
    return float(t.ppf(0.95, nu)) * scale, float(t.ppf(0.99, nu)) * scale, es


def discrete_var_es(outcomes: list[tuple[float, float]], alpha: float) -> tuple[float, float]:
    """VaR and ES of a discrete loss distribution [(loss, probability)] (worked example 4).

    VaR = the smallest loss l with P(L <= l) >= α; ES = mean of the worst (1 − α) probability."""
    cumulative, var = 0.0, 0.0
    for loss, p in sorted(outcomes):
        cumulative += p
        if cumulative >= alpha - 1e-12:
            var = loss
            break
    tail, left = 0.0, 1 - alpha
    for loss, p in sorted(outcomes, reverse=True):
        take = min(p, left)
        tail += take * loss
        left -= take
    return var, tail / (1 - alpha)

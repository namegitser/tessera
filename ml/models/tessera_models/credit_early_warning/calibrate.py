"""Probability calibration and the Brier score (P08 deep dive §7).

The credit probability is multiplied into expected loss (PD x LGD x EAD), so its scale must be
right, not just its ranking. Platt scaling, p = 1 / (1 + exp(a f + b)), has two parameters and is
the default on small data; it is fitted on a LATER time slice than training. Isotonic is compared.
"""

import numpy as np
from sklearn.isotonic import IsotonicRegression
from sklearn.linear_model import LogisticRegression


def platt(f: np.ndarray | float, a: float, b: float) -> np.ndarray:
    return np.asarray(1.0 / (1.0 + np.exp(a * np.asarray(f) + b)))


def fit_platt(scores: np.ndarray, y: np.ndarray) -> tuple[float, float]:
    """(a, b) by maximum likelihood: a logistic regression on the raw score, unregularised."""
    lr = LogisticRegression(C=1e6).fit(scores.reshape(-1, 1), y)
    return -float(lr.coef_[0, 0]), -float(lr.intercept_[0])


def fit_isotonic(scores: np.ndarray, y: np.ndarray) -> IsotonicRegression:
    return IsotonicRegression(out_of_bounds="clip").fit(scores, y)


def brier(p: np.ndarray, y: np.ndarray) -> float:
    return float(np.mean((np.asarray(p) - y) ** 2))


def brier_skill(p: np.ndarray, y: np.ndarray) -> float:
    """1 - Brier / Brier of always predicting the base rate."""
    return 1 - brier(p, y) / brier(np.full(len(y), float(np.mean(y))), y)

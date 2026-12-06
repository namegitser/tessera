"""Isolation Forest scoring (P08 deep dive §6).

s(x, psi) = 2^(-E[h(x)] / c(psi)); c(n) = 2 H(n-1) - 2 (n-1) / n, H(i) ~ ln i + Euler's gamma.
Anomalies are few and different, so random splits isolate them in few steps (short paths, s near
1); s = 0.5 is an average point. scikit-learn's score_samples returns -s.
"""

import math

import numpy as np
from sklearn.ensemble import IsolationForest

EULER_GAMMA = 0.5772156649


def avg_path_length(n: int) -> float:
    """c(n): average path length of an unsuccessful binary-search-tree search over n points."""
    return 2 * (math.log(n - 1) + EULER_GAMMA) - 2 * (n - 1) / n


def score_from_path(mean_path: float, n: int) -> float:
    return float(2 ** (-mean_path / avg_path_length(n)))


def fit_reference(x: np.ndarray, seed: int, n_trees: int = 200) -> IsolationForest:
    """A forest fit on a history window: the registered `price-anomaly` model, so the reference
    distribution a day is judged against is pinned and auditable."""
    return IsolationForest(n_estimators=n_trees, random_state=seed).fit(np.nan_to_num(x))


def fit_score(x: np.ndarray, seed: int, n_trees: int = 200) -> np.ndarray:
    """Anomaly score s per row (higher = more anomalous). Unsupervised: fit and score one day's
    universe together; the review queue takes the top 20, so no contamination threshold."""
    x = np.nan_to_num(x)  # a missing feature counts as "no deviation"; IF takes no NaN
    model = IsolationForest(n_estimators=n_trees, random_state=seed).fit(x)
    scores: np.ndarray = -model.score_samples(x)
    return scores

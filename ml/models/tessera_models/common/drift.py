"""Population stability index for feature and prediction drift (P08 deep dive §11).

PSI = sum over bins of (a_i - e_i) ln(a_i / e_i); e = reference (training) shares, a = live shares.
Bins are fixed from the reference quantiles; empty bins get a small epsilon so the log exists.
< 0.1 stable, 0.1-0.2 moderate, > 0.2 significant: Tessera alerts above 0.2 (a digest item).
"""

import math
from collections.abc import Sequence

import numpy as np

EPS = 1e-4
ALERT = 0.2


def psi_from_shares(expected: Sequence[float], actual: Sequence[float]) -> float:
    total = 0.0
    for e, a in zip(expected, actual, strict=True):
        e, a = max(e, EPS), max(a, EPS)
        total += (a - e) * math.log(a / e)
    return total


def psi(reference: np.ndarray, live: np.ndarray, bins: int = 10) -> float:
    ref, cur = reference[~np.isnan(reference)], live[~np.isnan(live)]
    edges = np.unique(np.quantile(ref, np.linspace(0, 1, bins + 1)))
    edges[0], edges[-1] = -np.inf, np.inf
    e = np.histogram(ref, edges)[0] / len(ref)
    a = np.histogram(cur, edges)[0] / max(1, len(cur))
    return psi_from_shares(e.tolist(), a.tolist())

"""VaR backtesting (phase doc deep dive §5; blueprint §8.1, §13.1).

An exception is a day whose clean loss exceeds YESTERDAY's VaR. Over T = 250 days at 99%, about 2.5
are expected. Kupiec checks the count (two-sided: zero exceptions fails too, the model is too
conservative); Christoffersen checks that exceptions do not cluster; the conditional-coverage
statistic is their sum. The Basel traffic light only penalises too many exceptions.
"""

from collections.abc import Sequence
from math import log

from scipy.stats import chi2

VAR_P = 0.01
WINDOW = 250


def _xlogy(x: float, y: float) -> float:
    """x·ln(y) with 0·ln(0) = 0, the convention the likelihoods need."""
    return 0.0 if x == 0 else x * log(y)


def exceptions(pnl: Sequence[float], var_prev: Sequence[float]) -> list[int]:
    """1 where the loss (−P&L) is larger than the previous day's VaR (a positive loss)."""
    return [1 if -p > v else 0 for p, v in zip(pnl, var_prev, strict=True)]


def kupiec_pof(x: int, n: int = WINDOW, p: float = VAR_P) -> tuple[float, float]:
    """(LR_POF, p-value) for x exceptions in n days; χ² with 1 degree of freedom."""
    ph = x / n
    lr = -2 * (_xlogy(n - x, 1 - p) + _xlogy(x, p)) + 2 * (_xlogy(n - x, 1 - ph) + _xlogy(x, ph))
    return lr, float(chi2.sf(lr, df=1))


def christoffersen_ind(indicators: Sequence[int]) -> tuple[float, float]:
    """(LR_ind, p-value) from the day-to-day transition counts n00, n01, n10, n11."""
    n = [[0, 0], [0, 0]]
    for a, b in zip(indicators[:-1], indicators[1:], strict=True):
        n[a][b] += 1
    n00, n01, n10, n11 = n[0][0], n[0][1], n[1][0], n[1][1]
    p01 = n01 / (n00 + n01) if n00 + n01 else 0.0
    p11 = n11 / (n10 + n11) if n10 + n11 else 0.0
    pi = (n01 + n11) / (n00 + n01 + n10 + n11)
    l0 = _xlogy(n00 + n10, 1 - pi) + _xlogy(n01 + n11, pi)
    l1 = _xlogy(n00, 1 - p01) + _xlogy(n01, p01) + _xlogy(n10, 1 - p11) + _xlogy(n11, p11)
    lr = -2 * (l0 - l1)
    return lr, float(chi2.sf(lr, df=1))


def conditional_coverage(indicators: Sequence[int], p: float = VAR_P) -> tuple[float, float]:
    """(LR_cc, p-value) = LR_POF + LR_ind, χ² with 2 degrees of freedom."""
    lr = kupiec_pof(sum(indicators), len(indicators), p)[0] + christoffersen_ind(indicators)[0]
    return lr, float(chi2.sf(lr, df=2))


def traffic_light(x: int) -> str:
    """Basel 1996 zones for 250 days at 99%: GREEN 0–4, AMBER 5–9, RED 10+."""
    return "GREEN" if x <= 4 else "AMBER" if x <= 9 else "RED"

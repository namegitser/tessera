"""CI model gate for the VaR model (P07 step 9; blueprint §13.1 "VaR backtest blocks risk-model
releases").

    cd ml/risk && uv run python -m gate.var_backtest_gate      # exit 1 = the gate blocks

The candidate risk code (the covariance estimator behind the official parametric VaR) is
backtested on FIXED panels: each day's VaR uses only the previous 500 days, and that day's P&L on
the same positions decides the exception.

Design (additions to the phase doc, reasons in S30):
- Panels come from fixed seeds, not from DVC: CI has no DVC data, and a seeded generator is just as
  fixed. Each panel is a one-factor GARCH(1,1) world (α 0.08, β 0.91, long-run market vol 1% a
  day): volatility clusters as in real markets, which is what separates a reactive model (EWMA
  vols) from a slow one (the 500-day sample covariance).
- One 250-day backtest has low power (1 to 6 exceptions all "look like 1%"), so the gate pools
  PANELS panels = 1,250 days. Rules: no panel in the RED zone, pooled Kupiec p >= 0.05 and pooled
  conditional-coverage (LR_cc) p >= 0.05.
"""

import sys
from collections.abc import Callable
from dataclasses import dataclass

import numpy as np
from numpy.typing import NDArray

from tessera_risk.backtest import (
    WINDOW,
    conditional_coverage,
    exceptions,
    kupiec_pof,
    traffic_light,
)
from tessera_risk.covariance import hybrid_cov
from tessera_risk.var import parametric_var_es

Matrix = NDArray[np.float64]
PANEL_SEED = 20260316
HISTORY = 500
N_NAMES = 30
PANELS = 5
GARCH_ALPHA, GARCH_BETA = 0.08, 0.91
LONG_RUN_VAR = 1e-4  # market factor: 1% a day in the long run
MIN_P = 0.05


def fixed_panel(seed: int, t: int = HISTORY + WINDOW, n: int = N_NAMES) -> Matrix:
    """T×N returns: a market factor with GARCH(1,1) variance times a beta, plus noise."""
    rng = np.random.default_rng(seed)
    a, b = GARCH_ALPHA, GARCH_BETA
    omega = LONG_RUN_VAR * (1 - a - b)
    var = LONG_RUN_VAR
    market = np.empty(t)
    for i in range(t):
        market[i] = np.sqrt(var) * rng.standard_normal()
        var = omega + a * market[i] ** 2 + b * var  # yesterday's shock lifts today's variance
    beta = rng.uniform(0.6, 1.4, size=n)
    noise = rng.standard_normal((t, n)) * 0.006
    return np.asarray(np.outer(market, beta) + noise)


def fixed_positions(n: int = N_NAMES) -> NDArray[np.float64]:
    """A long-biased long/short book in USD (shorts negative)."""
    rng = np.random.default_rng(PANEL_SEED - 1)
    return np.asarray(rng.uniform(-40_000, 100_000, size=n))


def backtest_panel(seed: int, cov_fn: Callable[[Matrix], Matrix]) -> list[int]:
    """Exception indicators of parametric 99% VaR built on `cov_fn`, over the last 250 days."""
    panel, w = fixed_panel(seed), fixed_positions()
    var_prev, pnl = [], []
    for day in range(HISTORY, HISTORY + WINDOW):
        var_prev.append(parametric_var_es(w, cov_fn(panel[day - HISTORY : day]))[0])
        pnl.append(float(panel[day] @ w))
    return exceptions(pnl, var_prev)


@dataclass(frozen=True)
class GateResult:
    per_panel: list[int]  # exceptions in each panel's 250 days
    zones: list[str]
    kupiec_p: float  # pooled over every panel
    cc_p: float  # pooled

    @property
    def passed(self) -> bool:
        return "RED" not in self.zones and self.kupiec_p >= MIN_P and self.cc_p >= MIN_P


def run_gate(cov_fn: Callable[[Matrix], Matrix] = hybrid_cov) -> GateResult:
    runs = [backtest_panel(PANEL_SEED + i, cov_fn) for i in range(PANELS)]
    pooled = [hit for run in runs for hit in run]
    counts = [sum(run) for run in runs]
    return GateResult(
        counts,
        [traffic_light(x) for x in counts],
        kupiec_pof(sum(pooled), len(pooled))[1],
        conditional_coverage(pooled)[1],
    )


def main() -> None:
    r = run_gate()
    print(
        f"VaR model gate {'PASS' if r.passed else 'BLOCK'}: exceptions per panel {r.per_panel} "
        f"(zones {r.zones}), pooled {sum(r.per_panel)} of {PANELS * WINDOW} days, Kupiec "
        f"p = {r.kupiec_p:.4f} (need >= {MIN_P}), LR_cc p = {r.cc_p:.4f} (need >= {MIN_P})"
    )
    sys.exit(0 if r.passed else 1)


if __name__ == "__main__":
    main()

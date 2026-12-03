"""Log-space Brownian bridge between two daily closes (P01 deep dive §8, blueprint §3.3).

The path is a statistical simulation in float64 (NumPy), not money arithmetic. Every point
becomes a Decimal on the instrument's tick grid before it leaves this module, and both endpoints
are the exact vendor closes, so intraday P&L always converges to end-of-day P&L.
"""

from decimal import ROUND_HALF_EVEN, Decimal

import numpy as np


def bridge_path(
    prev_close: Decimal,
    close: Decimal,
    sigma_daily: float,
    n_steps: int,
    tick_size: Decimal,
    seed: int,
) -> list[Decimal]:
    """Return n_steps + 1 prices on the tick grid, from exactly prev_close to exactly close.

    Session time runs from 0 to T = 1 on an even grid. Given X_k = ln S(t_k), the next point is
    drawn conditionally on still having to reach x_T = ln(close) at T:

        X_{k+1} = X_k + dt/(T - t_k) * (x_T - X_k) + sigma * sqrt(dt (T - t_{k+1}) / (T - t_k)) * Z

    On the last step the drift factor is 1 and the noise factor is 0: the path is pinned.
    """
    rng = np.random.default_rng(seed)  # PCG64; the numpy version is pinned in uv.lock
    t = np.linspace(0.0, 1.0, n_steps + 1)
    x = np.empty(n_steps + 1)
    x[0] = np.log(float(prev_close))
    x_end = np.log(float(close))
    for k in range(n_steps):
        dt, remaining = t[k + 1] - t[k], 1.0 - t[k]
        mean = x[k] + dt / remaining * (x_end - x[k])
        sd = sigma_daily * np.sqrt(dt * (1.0 - t[k + 1]) / remaining)
        x[k + 1] = mean + sd * rng.standard_normal()

    prices = [_on_grid(Decimal(repr(float(np.exp(v)))), tick_size) for v in x]
    prices[0], prices[-1] = prev_close, close  # the exact vendor decimals, never a float round-trip
    return prices


def _on_grid(price: Decimal, tick_size: Decimal) -> Decimal:
    """Nearest multiple of the tick size (half-even, so no drift up or down across many ticks)."""
    return (price / tick_size).quantize(Decimal(1), rounding=ROUND_HALF_EVEN) * tick_size

"""The daily risk run for one business date (P07 deep dive §10; eod_close node 11).

Pure functions over NumPy and Decimal: the Spark entry point (spark_jobs/marts/risk_daily.py)
reads risk_mart, calls these, and writes the rows. VaR methods per book (and for FUND):
- HISTORICAL: last 500 days of returns, today's positions.
- PARAMETRIC (official): hybrid covariance (EWMA vols × Ledoit–Wolf correlation).
- MONTE_CARLO: 10,000 Student-t (ν = 5) scenarios with the hybrid covariance, seeded by date+book.

A security with fewer than 500 returns in the window is filled with the cross-sectional mean
return of each missing day (a β = 1 market proxy until the factor model of session 3) and listed
in `proxied_securities`; it is never silently dropped (pitfall 18).
"""

import json
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import numpy as np

from tessera_risk.backtest import (
    WINDOW,
    christoffersen_ind,
    conditional_coverage,
    kupiec_pof,
    traffic_light,
)
from tessera_risk.covariance import Matrix, hybrid_cov
from tessera_risk.data import MIN_HISTORY_DAYS, to_cents, to_float_vector
from tessera_risk.var import (
    VAR_CONFIDENCE,
    historical_var_es,
    mc_student_t,
    parametric_var_es,
    seed_for,
)

N_SCENARIOS = 10_000
T_NU = 5.0


def fill_proxies(
    returns: Matrix, ids: Sequence[str], min_days: int = MIN_HISTORY_DAYS
) -> tuple[Matrix, list[str]]:
    """Fill NaNs with the day's cross-sectional mean; list ids with fewer than min_days values."""
    counts = (~np.isnan(returns)).sum(axis=0)
    proxied = sorted(ids[j] for j in range(len(ids)) if counts[j] < min_days)
    day_mean = np.nanmean(returns, axis=1, keepdims=True)
    filled = np.where(np.isnan(returns), day_mean, returns)
    return np.nan_to_num(filled), proxied  # a day with no returns at all: 0


def var_rows(
    d: date,
    book_id: str,
    positions: Mapping[str, Decimal],
    returns: Matrix,
    ids: Sequence[str],
    n_scenarios: int = N_SCENARIOS,
    model_version: str = "unknown",
    input_snapshot_ids: str | None = None,
) -> list[dict[str, Any]]:
    """var_results rows (one per method) for one book; [] with fewer than 2 days of history."""
    window = returns[-MIN_HISTORY_DAYS:]
    if len(window) < 2 or not positions:
        return []
    held = sorted(positions)
    col = {s: j for j, s in enumerate(ids)}
    # Columns in held order; a security with no returns at all is an all-NaN column (proxied).
    panel = np.column_stack(
        [window[:, col[s]] if s in col else np.full(len(window), np.nan) for s in held]
    )
    filled, proxied = fill_proxies(panel, held)
    w = to_float_vector([positions[s] for s in held])  # the one Decimal → float step
    cov = hybrid_cov(filled)
    seed = seed_for(d, book_id)
    results = {
        "HISTORICAL": historical_var_es(w, filled),
        "PARAMETRIC": parametric_var_es(w, cov)[:2],
        "MONTE_CARLO": mc_student_t(w, cov, n=n_scenarios, nu=T_NU, seed=seed),
    }
    common = {
        "business_date": d,
        "book_id": book_id,
        "confidence": VAR_CONFIDENCE,
        "horizon_days": 1,
        "window_days": len(window),
        "proxied_securities": json.dumps(proxied),
        "model_version": model_version,
        "input_snapshot_ids": input_snapshot_ids,
        "computed_at": datetime.now(UTC),
    }
    return [
        common
        | {
            "method": method,
            "var_base": to_cents(var),
            "es_975_base": to_cents(es),
            "n_scenarios": n_scenarios if method == "MONTE_CARLO" else None,
            "seed": seed if method == "MONTE_CARLO" else None,
            "covariance_method": None if method == "HISTORICAL" else "EWMA_LW_HYBRID",
        }
        for method, (var, es) in results.items()
    ]


def clean_pnl(opening: Mapping[str, Decimal], todays_returns: Mapping[str, float]) -> Decimal:
    """Clean (hypothetical) P&L: yesterday's base market values × today's total base returns
    (= price + FX + dividend effects on opening positions; no trading, no fees)."""
    held = sorted(opening)
    w = to_float_vector([opening[s] for s in held])
    r = np.array([todays_returns.get(s, 0.0) for s in held])
    return to_cents(float(w @ r))


def backtest_row(
    d: date,
    book_id: str,
    method: str,
    var_prev: Decimal | None,
    pnl: Decimal,
    history: Sequence[int],
) -> dict[str, Any]:
    """backtest_results row: today's exception against yesterday's VaR, statistics over the last
    250 days (history = earlier indicators, oldest first). No VaR yesterday → no verdict today."""
    hit = None if var_prev is None else -pnl > var_prev
    window = list(history)[-(WINDOW - 1) :] + ([int(hit)] if hit is not None else [])
    x = sum(window)
    stats: dict[str, float | None] = dict.fromkeys(
        ("kupiec_lr", "kupiec_p", "christoffersen_lr", "christoffersen_p", "cc_lr", "cc_p")
    )
    if len(window) >= 2:
        stats["kupiec_lr"], stats["kupiec_p"] = kupiec_pof(x, len(window))
        stats["christoffersen_lr"], stats["christoffersen_p"] = christoffersen_ind(window)
        stats["cc_lr"], stats["cc_p"] = conditional_coverage(window)
    return {
        "business_date": d,
        "book_id": book_id,
        "method": method,
        "var_prev_day": var_prev,
        "clean_pnl": pnl,
        "is_exception": hit,
        "exceptions_250d": x,
        "traffic_light": traffic_light(x),
    } | stats

"""Price-quality features per security and date (P08 "Tables": price_anomaly_features; §6).

Inputs are the security's history as known at k(D), oldest first, ending with D. Returns come from
risk_mart.returns_daily (already split- and dividend-adjusted, one owner); closes are raw.
"""

import math
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

FEATURE_SET_VERSION = "price_fs_v1"
EWMA_LAMBDA = 0.94  # RiskMetrics daily decay (P08 table: ret_z_own)
WINDOW_52W = 252  # trading days


@dataclass(frozen=True)
class PriceHistory:
    closes: list[Decimal]  # up to 253 closes, the last is D's
    returns: list[float]  # same days; the last is D's adjusted return
    secondary_close: Decimal | None  # a second vendor's close for D, when there is one
    ca_today: bool  # a corporate action goes ex on D


def ewma_sigma(returns: list[float], lam: float = EWMA_LAMBDA) -> float | None:
    """sigma^2_t = lam * sigma^2_(t-1) + (1 - lam) * r^2_(t-1), seeded with the first square."""
    if not returns:
        return None
    var = returns[0] ** 2
    for r in returns[1:]:
        var = lam * var + (1 - lam) * r * r
    return math.sqrt(var) if var > 0 else None


def price_features(
    h: PriceHistory, sector_median: float | None, beta: float | None, index_return: float | None
) -> dict[str, Any]:
    price, prev = h.closes[-1], (h.closes[-2] if len(h.closes) > 1 else None)
    ret = h.returns[-1] if h.returns else None
    sigma = ewma_sigma(h.returns[:-1])
    unchanged = 0
    for a, b in zip(reversed(h.closes[:-1]), reversed(h.closes[1:]), strict=True):
        if a != b:
            break
        unchanged += 1
    window = h.closes[:-1][-WINDOW_52W:]
    outside = 0.0
    if window:
        hi, lo = max(window), min(window)
        outside = max(0.0, float((price - hi) / hi), float((lo - price) / lo))
    return {
        "price": price,
        "prev_price": prev,
        "ret_1d": ret,
        "ret_z_own": None if ret is None or sigma is None else ret / sigma,
        "ewma_vol_daily": sigma,
        "ret_vs_sector": None if ret is None or sector_median is None else ret - sector_median,
        "ret_vs_beta_index": (
            None
            if ret is None or beta is None or index_return is None
            else ret - beta * index_return
        ),
        "volume_change": None,  # no daily volume in the lakehouse yet (contract doc)
        "vendor_disagreement_bp": (
            None
            if h.secondary_close is None or price == 0
            else float(abs(price - h.secondary_close) / price * 10_000)
        ),
        "days_unchanged": unchanged,
        "pct_outside_52w": outside,
        "ca_flag": h.ca_today,
        "feature_set_version": FEATURE_SET_VERSION,
    }


def tick_return_z(tick_price: float, prev_close: float, ewma_vol_daily: float) -> float:
    """A tick's return against the last official close, z-scored by daily volatility (P09 §6).

    ONE definition, used by Feast's on-demand view in serving and by Spark in training: a tick at
    the closing price gets exactly the end-of-day ret_z_own the model was trained on ("if the day
    closed here, how anomalous would this price be?")."""
    if not prev_close or not ewma_vol_daily:
        return float("nan")
    return (tick_price / prev_close - 1) / ewma_vol_daily

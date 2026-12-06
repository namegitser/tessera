"""Stress tests (phase doc deep dive §8; blueprint §8.1).

Hypothetical shocks are LINEAR on today's exposures (rows of risk_mart.exposures_daily):
- equities: mv × ((1 + equity)(1 + fx) − 1); the FX shock applies to the shocked equity value, so
  combined ≠ sum of singles. Shorts gain when equities fall.
- FX convention (pitfall 13): "INR −10%" = the USD value of INR assets falls 10%, so USD/INR goes
  84.50 → 84.50 / 0.9 = 93.89 (not × 1.10, which is only −9.09%).
- loans: −spread duration × Δspread × principal, and −principal × time to reset × ΔSOFR (an upper
  bound of the value effect; the larger effect is on the borrower, which belongs to the credit
  model).
Historical scenarios replay each security's cumulative return over a window onto today's
positions; a security without returns in the window gets the window's average return (proxy) and
is flagged.
"""

from collections.abc import Mapping, Sequence
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any, Protocol

import yaml

from tessera_risk.data import to_cents

SCENARIOS = Path(__file__).resolve().parents[1] / "scenarios"
RESET_YEARS = 0.25  # quarterly resets: the coupon is fixed at most this long


class Shocks(Protocol):
    equity_pct: float
    fx_pct: dict[str, float]
    sofr_bp: float
    credit_spread_bp: float


def inr_shocked_rate(usd_inr: Decimal, inr_pct: float) -> Decimal:
    """USD/INR after the USD value of INR moves by inr_pct (−0.10 → rate / 0.9)."""
    shocked = usd_inr / Decimal(str(1 + inr_pct))
    return shocked.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def hypothetical(
    exposures: Sequence[Mapping[str, Any]], shocks: Shocks
) -> list[tuple[str, Decimal]]:
    """(security_id, P&L in USD cents) per exposure row."""
    out = []
    for e in exposures:
        mv = float(e["market_value_base"] or 0)
        if e["asset_class"] == "LOAN":
            principal = float(e.get("principal_outstanding") or 0)
            pnl = (
                -float(e.get("spread_duration") or 0) * shocks.credit_spread_bp / 10_000 * principal
            )
            pnl -= principal * RESET_YEARS * shocks.sofr_bp / 10_000
        else:
            fx = shocks.fx_pct.get(e["currency"], 0.0)
            pnl = mv * ((1 + shocks.equity_pct) * (1 + fx) - 1)
        out.append((e["security_id"], to_cents(pnl)))
    return out


def historical(
    exposures: Sequence[Mapping[str, Any]], window_returns: Mapping[str, float]
) -> tuple[list[tuple[str, Decimal]], list[str]]:
    """Replay cumulative window returns; returns (lines, proxied security ids)."""
    known = [r for r in window_returns.values()]
    proxy = sum(known) / len(known) if known else 0.0
    lines, proxied = [], []
    for e in exposures:
        sec = e["security_id"]
        if sec not in window_returns:
            proxied.append(sec)
        r = window_returns.get(sec, proxy)
        lines.append((sec, to_cents(float(e["market_value_base"] or 0) * r)))
    return lines, sorted(proxied)


def load_scenario(name: str) -> dict[str, Any]:
    """scenarios/<name>.yaml: HYPOTHETICAL with `shocks`, or HISTORICAL with `start`/`end`."""
    path = SCENARIOS / f"{name}.yaml"
    if not path.is_file():
        raise ValueError(f"unknown scenario {name!r}")
    loaded: dict[str, Any] = yaml.safe_load(path.read_text(encoding="utf-8"))
    return loaded


def scenario_names() -> list[str]:
    return sorted(p.stem for p in SCENARIOS.glob("*.yaml"))

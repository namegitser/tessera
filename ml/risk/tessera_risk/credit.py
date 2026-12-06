"""Private credit risk (phase doc deep dive §8 "spread duration", §9; blueprint §8.1).

A floater paying reference + s_c, discounted at reference + s_m: P = 1 + (s_c − s_m) A(s_m), with
the annuity A(s_m) = Σ τ DF_k. So spread duration ≈ A, and ΔV ≈ −A Δs × principal (LINEAR); the
exact P is the full revaluation (FULL_REVAL), the gap is convexity. Rate duration is at most the
time to the next reset: SOFR moves change the coupon, not the value (much).
EL = PD × LGD × EAD, EAD = principal + usage × undrawn.
"""

from decimal import Decimal

from tessera_risk.data import to_cents

BP = 10_000


def annuity_factor(rate: float, n: int, tau: float) -> float:
    """Σ_{k=1..n} τ / (1 + τ·rate)^k: periodic compounding at the all-in discount rate."""
    return sum(tau / (1 + tau * rate) ** k for k in range(1, n + 1))


def spread_shock_pnl(principal: float, spread_duration: float, spread_bp: float) -> float:
    """Linear: −A × Δs × principal."""
    return -spread_duration * spread_bp / BP * principal


def full_reval_pnl(principal: float, coupon: float, spread_bp: float, n: int, tau: float) -> float:
    """Exact: principal × (P − 1) with P = 1 − Δs × A(coupon + Δs)."""
    shocked = coupon + spread_bp / BP
    return principal * (-(spread_bp / BP) * annuity_factor(shocked, n, tau))


def expected_loss(
    pd: float, lgd: float, principal: float, undrawn: float = 0.0, usage: float = 0.0
) -> Decimal:
    """EL over the PD horizon, in cents. PD must be a default probability on that horizon."""
    return to_cents(pd * lgd * (principal + usage * undrawn))

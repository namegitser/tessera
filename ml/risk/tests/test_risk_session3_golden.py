"""P07 session 3 golden numbers (step 10; deep dive §6–§9). Expected values copied from the doc."""

from datetime import date
from decimal import Decimal

import numpy as np
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import ValidationError

from tessera_risk.api import CustomShocks, InMemoryStore, get_risk, run_stress_test
from tessera_risk.credit import annuity_factor, expected_loss, full_reval_pnl, spread_shock_pnl
from tessera_risk.decomposition import euler, factor_risk
from tessera_risk.factors import cross_section, pca_factors
from tessera_risk.stress import hypothetical, inr_shocked_rate

CENT = 0.005
D = date(2026, 3, 16)
W2 = np.array([138_000.0, 23_905.33])
COV2 = np.array([[1.0, 0.3], [0.3, 1.0]]) * np.outer([0.02, 0.015], [0.02, 0.015])
S3 = np.array([0.02, 0.025, 0.015])
C3 = np.array([[1.0, 0.6, 0.3], [0.6, 1.0, 0.25], [0.3, 0.25, 1.0]])
COV3 = C3 * np.outer(S3, S3)
W3 = np.array([138_000.0, -23_500.0, 23_905.33])


def _equity(sec: str, mv: str, ccy: str = "USD") -> dict[str, object]:
    return {"security_id": sec, "asset_class": "EQUITY", "currency": ccy,
            "market_value_base": Decimal(mv)}  # fmt: skip


L1 = {"security_id": "L1", "asset_class": "LOAN", "currency": "USD",
      "market_value_base": Decimal("500000"), "principal_outstanding": Decimal("500000"),
      "spread_duration": 3.1827}  # fmt: skip
PART22 = [_equity("A", "138000"), _equity("B", "-23500"), _equity("C", "23905.33", "INR")]


def test_pca_equicorrelation() -> None:
    corr = np.full((3, 3), 0.5) + 0.5 * np.eye(3)
    share, loadings, values = pca_factors(corr, k=3)
    assert values == pytest.approx([2.0, 0.5, 0.5])
    assert share[0] == pytest.approx(2.0 / 3, abs=5e-4)
    assert np.all(np.sign(loadings[:, 0]) == np.sign(loadings[0, 0]))  # PC1: all one sign


def test_cross_section_recovers_factor_returns() -> None:
    rng = np.random.default_rng(1)
    x = np.column_stack([np.ones(50), rng.standard_normal(50)])  # intercept + one style
    r = x @ np.array([0.01, -0.02])
    f, resid, r2 = cross_section(r, x, np.ones(50))
    assert f == pytest.approx([0.01, -0.02]) and r2 == pytest.approx(1.0)
    assert np.allclose(resid, 0)


def test_factor_specific_split() -> None:
    out = factor_risk(W3, np.array([[1.2], [0.9], [0.6]]), np.array([[0.012**2]]),
                      np.array([0.014, 0.018, 0.012]) ** 2)  # fmt: skip
    assert out.exposures[0] == pytest.approx(158_793.20, abs=CENT)
    assert out.factor_sigma == pytest.approx(1_905.52, abs=CENT)
    assert out.specific_sigma == pytest.approx(1_998.46, abs=CENT)
    assert out.total_sigma == pytest.approx(2_761.31, abs=CENT)
    assert out.factor_share == pytest.approx(0.476, abs=5e-4)
    assert out.factor_contrib.sum() + out.specific_contrib == pytest.approx(out.total_sigma)


def test_euler_two_asset() -> None:
    mcr, cr, cvar = euler(W2, COV2, z=2.326)
    assert mcr == pytest.approx([0.019859, 0.006163], abs=5e-7)
    assert cr == pytest.approx([2_740.57, 147.33], abs=CENT)
    assert cvar.sum() == pytest.approx(6_717.26, abs=CENT)


def test_euler_three_asset_hedge_negative() -> None:
    _, cr, cvar = euler(W3, COV3, z=2.326)
    assert cr == pytest.approx([2_695.08, -264.17, 144.75], abs=CENT)
    assert cr.sum() == pytest.approx(2_575.66, abs=CENT)
    assert cvar.sum() == pytest.approx(5_990.98, abs=CENT)
    without_b = np.sqrt(W2 @ COV3[np.ix_([0, 2], [0, 2])] @ W2)
    assert without_b - cr.sum() == pytest.approx(312.25, abs=0.01)  # incremental ≠ CR


@settings(max_examples=50, deadline=None)
@given(seed=st.integers(0, 100_000), n=st.integers(1, 12))
def test_euler_property(seed: int, n: int) -> None:
    rng = np.random.default_rng(seed)
    a = rng.standard_normal((n, n))
    cov = a @ a.T + 1e-6 * np.eye(n)
    w = rng.uniform(-1e5, 1e5, size=n)
    _, cr, cvar = euler(w, cov, z=2.326348)
    sigma = float(np.sqrt(w @ cov @ w))
    assert cr.sum() == pytest.approx(sigma, rel=1e-9)
    assert cvar.sum() == pytest.approx(2.326348 * sigma, rel=1e-9)


def test_spread_duration_floater() -> None:
    a = annuity_factor(0.113, n=16, tau=0.25)
    assert a == pytest.approx(3.1827, abs=5e-5)
    assert spread_shock_pnl(500_000, a, 300) == pytest.approx(-47_740.54, abs=0.5)
    assert full_reval_pnl(500_000, coupon=0.113, spread_bp=300, n=16, tau=0.25) == pytest.approx(
        -45_098.55, abs=0.5
    )


def test_stress_equity_minus_15() -> None:
    lines = hypothetical(PART22, CustomShocks(equity_pct=-0.15))
    assert sum(p for _, p in lines) == Decimal("-20760.80")
    assert dict(lines)["B"] == Decimal("3525.00")  # the short gains


def test_stress_combined() -> None:
    shocks = CustomShocks(equity_pct=-0.15, fx_pct={"INR": -0.10}, credit_spread_bp=300)
    lines = dict(hypothetical([*PART22, L1], shocks))
    assert lines["C"] == Decimal("-5617.75")
    # −70,533.30 in the doc uses the unrounded A; 3.1827 gives −47,740.50 on the loan.
    assert sum(lines.values()) == pytest.approx(Decimal("-70533.30"), abs=Decimal("0.10"))


def test_inr_shock_convention() -> None:
    assert inr_shocked_rate(Decimal("84.50"), -0.10) == Decimal("93.89")
    lines = dict(hypothetical([PART22[2]], CustomShocks(fx_pct={"INR": -0.10})))
    assert lines["C"] == Decimal("-2390.53")


def test_el() -> None:
    assert expected_loss(0.03, 0.35, 500_000) == Decimal("5250.00")
    assert expected_loss(0.03, 0.35, 500_000, undrawn=100_000, usage=0.5) == Decimal("5775.00")


def test_custom_shock_bounds() -> None:
    with pytest.raises(ValidationError):
        CustomShocks(equity_pct=-15)  # meant −15%, written as −1,500%
    with pytest.raises(ValidationError):
        CustomShocks(fx_pct={"INR": -10})
    assert CustomShocks(equity_pct=-0.15).equity_pct == -0.15


def test_run_stress_test_loan_line_via_api() -> None:
    store = InMemoryStore(exposures={("TSR-PCRD", D): [L1]})
    result = run_stress_test("TSR-PCRD", D, shocks=CustomShocks(credit_spread_bp=300), store=store)
    assert result.lines[0].security_id == "L1"
    assert result.lines[0].pnl_base == pytest.approx(Decimal("-47740.54"), abs=Decimal("0.5"))
    assert result.method == "LINEAR" and result.total_pnl_base == result.lines[0].pnl_base


def test_run_stress_test_named_scenario_and_get_risk() -> None:
    store = InMemoryStore(
        exposures={("TSR-USLS", D): PART22[:2]},
        var_results={("TSR-USLS", D): [{"method": "PARAMETRIC", "var_base": Decimal("6718.27")}]},
    )
    result = run_stress_test("TSR-USLS", D, scenario="hypo_equity_-15", store=store)
    assert result.total_pnl_base == Decimal("-17175.00")
    assert get_risk("TSR-USLS", D, "VAR", store=store)["rows"][0]["var_base"] == Decimal("6718.27")
    with pytest.raises(ValueError, match="exactly one"):
        run_stress_test("TSR-USLS", D, store=store)

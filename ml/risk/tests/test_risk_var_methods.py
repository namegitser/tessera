"""Historical and Monte Carlo VaR, ES and coherence (P07 step 6; deep dive §4.1, §4.3, §4.5).
Expected values are copied from the phase doc."""

import math
from datetime import date

import numpy as np
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from tessera_risk.var import (
    discrete_var_es,
    historical_var_es,
    mc_fhs,
    mc_normal,
    mc_student_t,
    parametric_var_es,
    seed_for,
    t_multipliers,
    var_es_from_pnl,
)

CENT = 0.005
W = np.array([138_000.0, 23_905.33])
SIGMA = np.array([0.02, 0.015])
COV = np.array([[1.0, 0.3], [0.3, 1.0]]) * np.outer(SIGMA, SIGMA)

# Worked example 2: 20 days of (r_A, r_C) in percent.
TOY = np.array(
    [
        (0.4, 0.1), (-1.1, -0.5), (0.8, 1.2), (-2.9, -1.0), (1.5, 0.6),
        (0.2, -0.4), (-0.6, 0.3), (-4.2, -2.5), (1.9, 0.9), (0.0, 0.4),
        (-1.8, -0.2), (0.7, -0.8), (2.4, 1.0), (-0.3, 0.6), (-3.1, -1.6),
        (1.1, 0.2), (-0.9, -1.3), (0.5, 0.0), (-1.4, 0.5), (2.0, 1.1),
    ]
) / 100  # fmt: skip


def test_historical_toy_window() -> None:
    assert (TOY @ W)[7] == pytest.approx(-6_393.63, abs=CENT)  # day 8
    var, es = historical_var_es(W, TOY, alpha=0.90, alpha_es=0.90)
    assert var == pytest.approx(4_660.49, abs=CENT)  # 2nd worst loss: k = ceil(20 × 0.10)
    assert es == pytest.approx(5_527.06, abs=CENT)


def test_historical_k_index_500() -> None:
    pnl = -np.arange(1.0, 501.0)  # losses 1..500: the worst is 500
    var, es = var_es_from_pnl(pnl, alpha=0.99, alpha_es=0.975)
    assert var == 496.0  # 5th worst
    assert es == pytest.approx((sum(range(489, 501)) + 0.5 * 488) / 12.5)  # 12 + ½ of the 13th


def test_es_fraction_12_5() -> None:
    losses = np.zeros(500)
    losses[:13] = 100.0  # 13 equal tail losses
    _, es = var_es_from_pnl(-losses, alpha=0.99, alpha_es=0.975)
    assert es == pytest.approx(100.0)


def test_t5_multipliers() -> None:
    m95, m99, es975 = t_multipliers(nu=5.0)
    assert m95 == pytest.approx(1.5608, abs=5e-5)
    assert m99 == pytest.approx(2.6065, abs=5e-5)
    assert es975 == pytest.approx(2.7278, abs=5e-5)


def test_mc_normal_converges_to_parametric() -> None:
    var_p, _, sigma_p = parametric_var_es(W, COV)
    var_mc, _ = mc_normal(W, COV, n=10_000, seed=seed_for(date(2026, 3, 16), "TSR-USLS"))
    assert abs(var_mc - var_p) <= 3 * 0.0373 * sigma_p


def test_mc_student_t_has_fatter_99_tail_than_normal() -> None:
    seed = seed_for(date(2026, 3, 16), "FUND")
    var_t, es_t = mc_student_t(W, COV, n=200_000, nu=5.0, seed=seed)
    sigma_p = parametric_var_es(W, COV)[2]
    assert var_t / sigma_p == pytest.approx(2.6065, rel=0.03)
    assert es_t / sigma_p == pytest.approx(2.7278, rel=0.03)


def test_mc_seed_deterministic() -> None:
    d = date(2026, 3, 16)
    assert seed_for(d, "TSR-USLS") == seed_for(d, "TSR-USLS") != seed_for(d, "TSR-INEQ")
    a = mc_student_t(W, COV, seed=seed_for(d, "TSR-USLS"))
    b = mc_student_t(W, COV, seed=seed_for(d, "TSR-USLS"))
    assert a == b


def test_fhs_rescales_history_to_todays_vol() -> None:
    rng = np.random.default_rng(3)
    returns = rng.standard_normal((500, 2)) * 0.01
    sig_hist = np.full((500, 2), 0.01)
    calm, _ = mc_fhs(W, returns, sig_hist, np.array([0.01, 0.01]), seed=1)
    stressed, _ = mc_fhs(W, returns, sig_hist, np.array([0.02, 0.02]), seed=1)
    assert stressed == pytest.approx(2 * calm)  # same bootstrap rows, twice the volatility


def test_non_subadditivity_example() -> None:
    one = [(0.0, 0.96), (100.0, 0.04)]
    two = [(0.0, 0.96**2), (100.0, 2 * 0.04 * 0.96), (200.0, 0.04**2)]
    var1, es1 = discrete_var_es(one, alpha=0.95)
    var2, es2 = discrete_var_es(two, alpha=0.95)
    assert (var1, var2) == (0.0, 100.0)  # VaR: 0 + 0 < 100, diversification "added" risk
    assert es1 == pytest.approx(80.0)
    assert es2 == pytest.approx(103.2) and es2 <= 2 * es1


@settings(max_examples=25, deadline=None)
@given(c=st.floats(min_value=0.1, max_value=50.0), seed=st.integers(0, 10_000))
def test_homogeneity_for_all_methods(c: float, seed: int) -> None:
    rng = np.random.default_rng(seed)
    returns = rng.standard_normal((300, 3)) * 0.01
    w = rng.uniform(-1e5, 1e5, size=3)
    cov = np.cov(returns, rowvar=False)
    pairs = [
        (historical_var_es(w, returns), historical_var_es(c * w, returns)),
        (parametric_var_es(w, cov)[:2], parametric_var_es(c * w, cov)[:2]),
        (mc_student_t(w, cov, n=2_000, seed=seed), mc_student_t(c * w, cov, n=2_000, seed=seed)),
    ]
    for base, scaled in pairs:
        assert scaled[0] == pytest.approx(c * base[0], rel=1e-9)
        assert scaled[1] == pytest.approx(c * base[1], rel=1e-9)


def test_cash_does_not_change_var() -> None:
    rng = np.random.default_rng(5)
    returns = rng.standard_normal((500, 2)) * 0.01
    with_cash = np.hstack([returns, np.zeros((500, 1))])  # cash: zero return every day
    assert historical_var_es(W, returns) == historical_var_es(np.append(W, 1e6), with_cash)


@settings(max_examples=25, deadline=None)
@given(seed=st.integers(0, 10_000))
def test_es_is_at_least_var_at_the_same_confidence(seed: int) -> None:
    pnl = np.random.default_rng(seed).standard_t(4, size=500) * 1000
    var, es = var_es_from_pnl(pnl, alpha=0.975, alpha_es=0.975)
    assert es >= var - 1e-9
    assert math.isfinite(es)

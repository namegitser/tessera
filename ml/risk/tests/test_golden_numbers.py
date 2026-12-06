"""Golden numbers for P07 session 1 (phase doc "Domain concepts" and deep dive §3; Domain Doc
16.2, Part 22). Every expected value is copied from the phase doc, never computed by the code
under test. Risk numbers are estimates, so they compare with a tolerance (ADR 0018), unlike the
golden NAV, which compares exactly."""

from decimal import Decimal

import numpy as np
import pytest

from tessera_risk.covariance import ewma_variance_update, ledoit_wolf_cov, sample_cov
from tessera_risk.returns import base_return, fx_return, local_return
from tessera_risk.var import parametric_var_es, portfolio_sigma

CENT = 0.005  # half a cent: the doc's numbers are rounded to cents

# Part 22: Stock A USD 138,000 at daily σ 2%; Stock C USD 23,905.33 at σ 1.5%; correlation 0.3.
W = np.array([138_000.0, 23_905.33])
SIGMA = np.array([0.02, 0.015])
CORR = np.array([[1.0, 0.3], [0.3, 1.0]])
COV = CORR * np.outer(SIGMA, SIGMA)


def test_parametric_two_asset_domain_doc() -> None:
    sigma_p = portfolio_sigma(W, COV)
    assert sigma_p == pytest.approx(2_887.90, abs=CENT)
    var_doc, _, _ = parametric_var_es(W, COV, z=2.326)  # the Domain Doc's rounded quantile
    assert var_doc == pytest.approx(6_717.26, abs=CENT)
    var_exact, _, _ = parametric_var_es(W, COV)  # scipy's exact z(0.99) = 2.326348
    assert var_exact == pytest.approx(6_718.27, abs=CENT)
    # Diversification benefit with c rounded to 358.58 first, as the doc does.
    undiversified = 2.326 * (2_760.00 + 358.58)
    assert round(undiversified, 2) == pytest.approx(7_253.82)
    assert round(undiversified, 2) - round(var_doc, 2) == pytest.approx(536.56, abs=CENT)


def test_es_normal_ratio() -> None:
    sigma_p = portfolio_sigma(W, COV)
    _, es, _ = parametric_var_es(W, COV)
    assert es / sigma_p == pytest.approx(2.3378, abs=5e-5)
    assert es == pytest.approx(6_751.35, abs=CENT)


def test_ewma_update() -> None:
    # Yesterday σ = 2.00%, today's return −5.00%, λ = 0.94 → σ = 2.2935%.
    var = ewma_variance_update(prev_var=0.02**2, r=-0.05, lam=0.94)
    assert var == pytest.approx(0.000526)
    assert np.sqrt(var) == pytest.approx(0.022935, abs=5e-7)


def test_inr_base_return() -> None:
    # Stock C: local 1,000 → 1,010 (+1.00%); USD/INR 84.00 → 84.50 (INR falls 0.5917%).
    r_local = local_return(Decimal("1010"), Decimal("1000"))
    r_fx = fx_return(prev_rate=Decimal("84.00"), rate=Decimal("84.50"))
    assert float(r_fx) == pytest.approx(-0.005917, abs=5e-7)
    assert float(base_return(r_local, r_fx)) == pytest.approx(0.004024, abs=5e-7)
    # Check against Part 22's USD values: 23,809.52 → 23,905.33.
    assert 23_905.33 / 23_809.52 - 1 == pytest.approx(float(base_return(r_local, r_fx)), abs=1e-6)


def test_split_adjusted_return() -> None:
    # Stock B 48.00 → 23.50 on a 2-for-1 split day: raw −51.04%, adjusted 23.50/24.00 − 1.
    raw = local_return(Decimal("23.50"), Decimal("48.00"))
    assert float(raw) == pytest.approx(-0.5104, abs=5e-5)
    adjusted = local_return(Decimal("23.50"), Decimal("48.00"), split_ratio=Decimal(2))
    assert float(adjusted) == pytest.approx(-0.020833, abs=5e-7)


def test_dividend_is_added_back() -> None:
    # Total return: a 100.00 stock that goes ex a 1.00 dividend and closes at 99.00 returned 0%.
    assert local_return(Decimal("99.00"), Decimal("100.00"), dividend=Decimal("1.00")) == 0


def test_ledoit_wolf_invertible_when_T_lt_N() -> None:  # noqa: N802 (T and N are the doc's names)
    rng = np.random.default_rng(7)
    returns = rng.normal(0.0, 0.01, size=(100, 150))  # T = 100 days < N = 150 names
    assert np.linalg.matrix_rank(sample_cov(returns)) <= 99
    with pytest.raises(np.linalg.LinAlgError):
        np.linalg.cholesky(sample_cov(returns))
    np.linalg.cholesky(ledoit_wolf_cov(returns))  # positive definite: no exception

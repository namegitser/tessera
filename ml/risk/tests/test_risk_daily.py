"""The daily risk computation behind eod_close node 11 (P07 steps 7–8; deep dive §10)."""

from datetime import date
from decimal import Decimal

import numpy as np
import pytest

from tessera_risk.daily import backtest_row, clean_pnl, fill_proxies, var_rows

D = date(2026, 3, 16)


def panel(t: int, n: int, seed: int = 4) -> np.ndarray:
    return np.random.default_rng(seed).standard_normal((t, n)) * 0.01


def test_fill_proxies_lists_short_histories_and_fills_with_the_day_mean() -> None:
    r = panel(600, 3)
    r[:450, 2] = np.nan  # C has only 150 days
    filled, proxied = fill_proxies(r, ["A", "B", "C"], min_days=500)
    assert proxied == ["C"]
    assert not np.isnan(filled).any()
    assert filled[0, 2] == pytest.approx(np.mean(r[0, :2]))  # cross-sectional mean of the day


def test_var_rows_one_per_method_with_positive_losses_in_cents() -> None:
    r = panel(600, 2)
    rows = var_rows(D, "TSR-USLS", {"A": Decimal("138000.00"), "B": Decimal("-23500.00")}, r,
                    ["A", "B"], n_scenarios=2_000, model_version="abc")  # fmt: skip
    assert [row["method"] for row in rows] == ["HISTORICAL", "PARAMETRIC", "MONTE_CARLO"]
    for row in rows:
        assert row["var_base"] > 0 and row["var_base"] == row["var_base"].quantize(Decimal("0.01"))
        assert row["es_975_base"] >= row["var_base"] * Decimal("0.9")
        assert (row["confidence"], row["horizon_days"], row["window_days"]) == (0.99, 1, 500)
        assert row["proxied_securities"] == "[]"
    assert rows[1]["covariance_method"] == "EWMA_LW_HYBRID"
    assert rows[2]["n_scenarios"] == 2_000 and rows[2]["seed"] is not None


def test_var_rows_are_deterministic() -> None:
    args = (D, "FUND", {"A": Decimal(100_000)}, panel(600, 1), ["A"])
    first, second = var_rows(*args, model_version="x"), var_rows(*args, model_version="x")
    for a, b in zip(first, second, strict=True):
        assert a | {"computed_at": None} == b | {"computed_at": None}


def test_a_position_without_returns_is_proxied_not_dropped() -> None:
    rows = var_rows(D, "B1", {"A": Decimal(1000), "NEW": Decimal(1000)}, panel(600, 1), ["A"],
                    n_scenarios=1_000, model_version="x")  # fmt: skip
    assert rows[0]["proxied_securities"] == '["NEW"]'


def test_too_little_history_gives_no_rows() -> None:
    assert var_rows(D, "B1", {"A": Decimal(1)}, panel(1, 1), ["A"], model_version="x") == []


def test_clean_pnl_is_opening_positions_times_todays_returns() -> None:
    pnl = clean_pnl({"A": Decimal("138000"), "C": Decimal("23809.52")}, {"A": 0.0, "C": 0.004024})
    assert pnl == Decimal("95.81")  # C: 23,809.52 × 0.4024% (Part 22: 23,905.33 − 23,809.52)


def test_backtest_row_counts_exceptions_over_250_days() -> None:
    history = [0] * 245 + [1, 1, 1, 1]  # four earlier exceptions
    row = backtest_row(D, "TSR-USLS", "PARAMETRIC", Decimal("100.00"), Decimal("-150.00"), history)
    assert row["is_exception"] is True
    assert row["exceptions_250d"] == 5 and row["traffic_light"] == "AMBER"
    assert row["christoffersen_lr"] > 3.841  # five in a row: clustered
    no_var = backtest_row(D, "TSR-USLS", "PARAMETRIC", None, Decimal("-150.00"), [])
    assert no_var["is_exception"] is None and no_var["exceptions_250d"] == 0


def test_contribution_rows_sum_to_sigma_p() -> None:
    from tessera_risk.daily import contribution_rows

    r = panel(600, 3)
    pos = {"A": Decimal("138000"), "B": Decimal("-23500"), "C": Decimal("23905.33")}
    rows = contribution_rows(D, "TSR-USLS", pos, r, ["A", "B", "C"])
    assert [row["security_id"] for row in rows] == ["A", "B", "C"]
    assert sum(row["cr_share"] for row in rows) == pytest.approx(1.0)
    sigma = sum(row["cr"] for row in rows)
    var = sum(row["component_var"] for row in rows)
    assert float(var) == pytest.approx(2.326348 * float(sigma), rel=1e-4)


def test_stress_rows_have_lines_and_a_total_per_scenario() -> None:
    from tessera_risk.daily import stress_rows

    exposures = [{"security_id": "A", "asset_class": "EQUITY", "currency": "USD",
                  "market_value_base": Decimal("138000")}]  # fmt: skip
    rows = stress_rows(D, "TSR-USLS", exposures, [], np.empty((0, 0)), [])
    eq = [r for r in rows if r["scenario_id"] == "hypo_equity_-15"]
    assert {r["security_id"] for r in eq} == {"A", None}
    assert [r["pnl_base"] for r in eq if r["security_id"] is None] == [Decimal("-20700.00")]
    assert all(r["scenario_type"] == "HYPOTHETICAL" for r in rows)  # no 2008 data in the panel


def test_historical_scenario_replays_window_returns() -> None:
    from tessera_risk.daily import stress_rows

    dates = ["2020-02-19", "2020-02-20", "2020-03-23"]
    m = np.array([[0.0], [-0.10], [-0.10]])  # cumulative over (start, end]: 0.9 × 0.9 − 1
    exposures = [{"security_id": "A", "asset_class": "EQUITY", "currency": "USD",
                  "market_value_base": Decimal("1000")}]  # fmt: skip
    rows = stress_rows(D, "B", exposures, dates, m, ["A"])
    covid = [r for r in rows if r["scenario_id"] == "2020_covid" and r["security_id"] == "A"]
    assert covid[0]["pnl_base"] == Decimal("-190.00")


def test_pca_rows_write_factor_returns_and_book_exposures() -> None:
    from tessera_risk.daily import pca_rows

    r = panel(300, 6)
    factor_rows, exposure_rows = pca_rows(D, r, [f"S{i}" for i in range(6)],
                                          {"B1": {"S0": Decimal(1000)}}, k=3)  # fmt: skip
    assert [f["factor"] for f in factor_rows] == ["PC1", "PC2", "PC3"]
    assert all(f["model"] == "PCA_V1" for f in factor_rows)
    assert {(e["book_id"], e["factor"]) for e in exposure_rows} == {("B1", "PC1"), ("B1", "PC2"),
                                                                   ("B1", "PC3")}  # fmt: skip

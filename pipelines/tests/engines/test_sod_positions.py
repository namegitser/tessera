"""Spec for the start-of-day rebase (P04 step 9). Written first."""

from datetime import date
from decimal import Decimal

from spark_jobs.engines.core.corp_actions import Action
from spark_jobs.ibor.build_sod_positions import sod_rows

D = Decimal
DAY1 = date(2026, 3, 16)


def _eod(sec: str, qty: str, cost: str, price: str, fx: str = "1", ccy: str = "USD") -> dict:  # type: ignore[type-arg]
    return {
        "book_id": "TSR-USLS",
        "security_id": sec,
        "currency": ccy,
        "quantity": D(qty),
        "cost_local": D(cost),
        "price": D(price),
        "fx_rate": D(fx),
    }


def test_split_ex_today_rebases_quantity_cost_and_previous_close() -> None:
    """Stock B: -500 @ cost 50, close 48, 2-for-1 ex D -> SOD -1,000 @ 25, previous close 24.00."""
    actions = {"B": [Action("CA-B", "SPLIT", ratio_num=D(2), ratio_den=D(1))]}

    (row,) = sod_rows(DAY1, [_eod("B", "-500", "-25000", "48")], actions)

    assert (row["sod_quantity"], row["sod_avg_cost"], row["prev_close_adj"]) == (
        D(-1000),
        D(25),
        D(24),
    )
    assert row["corp_actions_applied"] == "CA-B" and row["business_date"] == DAY1


def test_no_action_carries_the_abor_forward() -> None:
    (row,) = sod_rows(DAY1, [_eod("A", "1000", "100000", "110")], {})

    assert (row["sod_quantity"], row["sod_avg_cost"], row["prev_close_adj"]) == (
        D(1000),
        D(100),
        D(110),
    )
    assert row["corp_actions_applied"] is None


def test_the_previous_fixing_comes_with_the_position() -> None:
    (row,) = sod_rows(DAY1, [_eod("C", "2000", "1900000", "1000", fx="84.00", ccy="INR")], {})

    assert (row["fx_rate_prev"], row["currency"]) == (D("84.00"), "INR")


def test_a_dividend_changes_no_baseline() -> None:
    actions = {"A": [Action("CA-A", "DIVIDEND", cash_amount=D("0.50"))]}

    (row,) = sod_rows(DAY1, [_eod("A", "1000", "100000", "110")], actions)

    assert row["sod_quantity"] == D(1000) and row["corp_actions_applied"] is None


def test_seed_bootstrap_refuses_a_missing_fx_rate(tmp_path, monkeypatch) -> None:  # type: ignore[no-untyped-def]
    import pytest

    from spark_jobs.ibor import build_sod_positions

    # A one-row INR seed in a temporary repo layout: the real seeds are DVC data, absent in CI.
    (tmp_path / "simulators/trade-generator/config").mkdir(parents=True)
    (tmp_path / "simulators/trade-generator/config/sim.yaml").write_text(
        "books:\n  TSR-INEQ:\n    seed_file: seed.csv\n", encoding="utf-8"
    )
    (tmp_path / "seed.csv").write_text(
        "security_id,currency,quantity,seed_price\nC,INR,2000,1010.00\n", encoding="utf-8"
    )
    monkeypatch.setattr(build_sod_positions, "REPO", tmp_path)
    with pytest.raises(SystemExit, match="USD/INR"):
        build_sod_positions.seed_positions({"USD": D(1)})  # no INR rate: must not silently use 1

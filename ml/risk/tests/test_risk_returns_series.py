"""A security's daily return series on the union calendar (phase doc deep dive §1, steps 1–3):
corporate-action adjustment, market holidays, stale prices and FX returns."""

from datetime import UTC, date, datetime
from decimal import Decimal

import pytest

from tessera_risk.returns import Close, fx_returns, security_returns, union_calendar

KNOWN = datetime(2026, 3, 17, 1, 0, tzinfo=UTC)
MON, TUE, WED, THU, FRI = (date(2026, 3, d) for d in (16, 17, 18, 19, 20))


def close(price: str, d: date = MON) -> Close:
    return Close(Decimal(price), "yfinance.us_eod", KNOWN)


def test_union_calendar_drops_weekends_and_days_every_market_is_closed() -> None:
    closed = {"XNYS": {TUE, WED}, "XNSE": {WED}}
    days = union_calendar(date(2026, 3, 14), date(2026, 3, 22), closed)
    assert days == [MON, TUE, THU, FRI]  # Sat/Sun dropped, WED closed everywhere, TUE NSE open


def test_first_close_starts_the_series_without_a_return() -> None:
    rows = security_returns([MON, TUE], {MON: close("100"), TUE: close("101")}, {}, {}, set())
    assert [r.business_date for r in rows] == [TUE]
    assert rows[0].return_local == Decimal("0.01")
    assert rows[0].price_quality == "OK"
    assert rows[0].is_filled is False
    assert rows[0].known_from == KNOWN


def test_holiday_is_filled_with_zero_and_next_day_covers_both() -> None:
    closes = {MON: close("100"), WED: close("110")}
    rows = security_returns([MON, TUE, WED], closes, {}, {}, holidays={TUE})
    assert [(r.business_date, r.return_local, r.is_filled, r.price_quality) for r in rows] == [
        (TUE, Decimal(0), True, "HOLIDAY"),
        (WED, Decimal("0.1"), False, "OK"),
    ]


def test_missing_close_on_an_open_day_is_flagged_stale() -> None:
    closes = {MON: close("100"), THU: close("100")}
    rows = security_returns([MON, TUE, WED, THU], closes, {}, {}, set())
    assert [r.price_quality for r in rows] == ["STALE:1d", "STALE:2d", "OK"]
    assert all(r.is_filled for r in rows[:2])


def test_split_adjustment_accumulates_into_adj_factor() -> None:
    # 2-for-1 split ex on TUE: 48.00 → 23.50 is −2.08%, and the factor doubles from then on.
    closes = {MON: close("48.00"), TUE: close("23.50"), WED: close("23.50")}
    rows = security_returns([MON, TUE, WED], closes, {TUE: Decimal(2)}, {}, set())
    assert float(rows[0].return_local) == pytest.approx(-0.020833, abs=5e-7)
    assert [r.adj_factor for r in rows] == [Decimal(2), Decimal(2)]
    assert rows[1].return_local == 0


def test_split_on_a_holiday_applies_on_the_next_close() -> None:
    closes = {MON: close("48.00"), WED: close("23.50")}
    rows = security_returns([MON, TUE, WED], closes, {TUE: Decimal(2)}, {}, holidays={TUE})
    assert rows[0].return_local == 0  # the holiday row carries no price move
    assert float(rows[1].return_local) == pytest.approx(-0.020833, abs=5e-7)


def test_fx_returns_use_the_latest_rate_dated_on_or_before_each_day() -> None:
    # USD/INR (INR per USD). FRED lags: no rate for WED, so WED uses TUE's rate (FX return 0).
    rates = {MON: Decimal("84.00"), TUE: Decimal("84.50"), THU: Decimal("84.50")}
    out = fx_returns([MON, TUE, WED, THU], rates)
    assert MON not in out  # no earlier rate to compare with
    assert float(out[TUE]) == pytest.approx(-0.005917, abs=5e-7)
    assert out[WED] == 0 and out[THU] == 0

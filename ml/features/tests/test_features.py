"""Point-in-time feature functions (P08 steps 3–6; deep dive §1, §2, §6, §7).

Expected values come from the phase doc's worked examples, never from the code. The doc's 18:55 IST
cutoff is superseded by ADR 0013: k(D) = D+1 07:00 IST = D+1 01:30 UTC.
"""

import math
from datetime import UTC, date, datetime
from decimal import Decimal

import pytest

from tessera_features.asof import cutoff, open_at, status_at
from tessera_features.borrower_features import Financials, borrower_features
from tessera_features.break_features import BreakContext, BreakRow, break_features
from tessera_features.labels import Fault, label_breaks
from tessera_features.price_features import PriceHistory, price_features

D = date(2026, 3, 16)
K = datetime(2026, 3, 17, 1, 30, tzinfo=UTC)


def brk(**over: object) -> BreakRow:
    base: dict[str, object] = {
        "break_id": "b1",
        "natural_key": "POSITION|PB-ALPHA|ACC1|SEC-B",
        "business_date": D,
        "recon_type": "POSITION",
        "break_type": "QUANTITY",
        "counterparty_id": "PB-ALPHA",
        "account_id": "ACC1",
        "book_id": "TSR-USLS",
        "security_id": "SEC-B",
        "internal_qty": None,
        "external_qty": None,
        "internal_price": None,
        "external_price": None,
        "diff_local": None,
        "qty_effect_local": None,
        "diff_base": None,
        "rule_cause_hint": None,
    }
    base.update(over)
    return BreakRow(**base)  # type: ignore[arg-type]


CTX = BreakContext(
    security_type="EQUITY",
    last_trade_date=None,
    ca_ex_dates=[],
    prior_break_dates=[],
    open_yesterday=False,
)


# ---- the knowledge cutoff (step 3)


def test_cutoff_is_next_morning_07_00_ist_in_utc() -> None:
    assert cutoff(D) == K


def test_status_at_sees_only_events_known_by_the_cutoff() -> None:
    """The leakage example of deep dive §1: at k only the OPEN version is visible."""
    events = [
        (datetime(2026, 3, 16, 13, 22, tzinfo=UTC), "OPEN"),
        (datetime(2026, 3, 17, 3, 40, tzinfo=UTC), "INVESTIGATING"),
        (datetime(2026, 3, 17, 6, 0, tzinfo=UTC), "RESOLVED"),
    ]
    assert status_at(events, K) == "OPEN"
    assert open_at(events, K) is True
    assert open_at(events, datetime(2026, 3, 18, tzinfo=UTC)) is False
    assert status_at([], K) is None


# ---- break features (step 4)


def test_stock_b_missed_split_quantity_break() -> None:
    """Fund applied a 2-for-1 split, the broker did not: our quantity is twice theirs and the whole
    difference is a quantity effect."""
    row = brk(
        internal_qty=Decimal(2000),
        external_qty=Decimal(1000),
        internal_price=Decimal(50),
        external_price=Decimal(50),
        diff_local=Decimal(50000),
        qty_effect_local=Decimal(50000),
        diff_base=Decimal(50000),
        rule_cause_hint="MISSED_CORP_ACTION",
    )
    f = break_features(row, BreakContext("EQUITY", None, [date(2026, 3, 16)], [], False))
    assert f["qty_ratio"] == pytest.approx(2.0)
    assert f["frac_mv_from_qty"] == pytest.approx(1.0)
    assert f["ca_within_3d"] is True
    assert f["break_kind"] == "QUANTITY"
    assert f["amount_sign"] == 1
    assert f["log_abs_amount"] == pytest.approx(10.819798, abs=1e-6)  # ln(50,001)


def test_stock_a_timing_break_matches_unsettled_quantity() -> None:
    row = brk(
        security_id="SEC-A",
        internal_qty=Decimal(1500),
        external_qty=Decimal(1000),
        diff_base=Decimal(-25000),
        rule_cause_hint="TIMING",
    )
    f = break_features(row, CTX)
    assert f["unsettled_qty_match"] is True
    assert f["amount_sign"] == -1
    assert f["ca_within_3d"] is False


def test_one_sided_and_cash_breaks() -> None:
    one = break_features(brk(break_type="EXTERNAL_ONLY", external_qty=Decimal(10)), CTX)
    assert one["break_kind"] == "ONE_SIDED"
    assert one["qty_ratio"] is None  # XGBoost learns a default direction for missing values
    cash = break_features(brk(recon_type="CASH_BALANCE", break_type="EXTERNAL_ONLY"), CTX)
    assert cash["break_kind"] == "CASH"


def test_price_diff_in_basis_points() -> None:
    f = break_features(
        brk(break_type="PRICE", internal_price=Decimal("100.50"), external_price=Decimal("100.00")),
        CTX,
    )
    assert f["price_diff_bp"] == pytest.approx(50.0)


def test_history_features_count_business_days() -> None:
    ctx = BreakContext(
        security_type="EQUITY",
        last_trade_date=date(2026, 3, 12),  # Thu -> Mon 16th = 2 business days
        ca_ex_dates=[date(2026, 3, 20)],  # Fri: 4 business days later, outside +-3
        prior_break_dates=[date(2026, 3, 13), date(2026, 3, 12), date(2025, 1, 2)],  # last too old
        open_yesterday=True,
    )
    f = break_features(brk(), ctx)
    assert f["days_since_trade"] == 2
    assert f["ca_within_3d"] is False
    assert f["sec_break_rate_60d"] == pytest.approx(2 / 60)
    assert f["existed_yesterday"] is True


# ---- price features (step 5)


def test_price_features_moves_staleness_and_52_week_range() -> None:
    h = PriceHistory(
        closes=[Decimal(100)] * 250 + [Decimal(120), Decimal(120), Decimal(120), Decimal(160)],
        returns=[0.01, -0.01] * 120 + [0.0, 0.0, 0.0, 0.3333333],
        secondary_close=Decimal(158),
        ca_today=False,
    )
    f = price_features(h, sector_median=0.01, beta=1.2, index_return=0.02)
    assert f["price"] == Decimal(160)
    assert f["prev_price"] == Decimal(120)
    assert f["ret_1d"] == pytest.approx(0.3333333)
    assert f["ret_vs_sector"] == pytest.approx(0.3233333)
    assert f["ret_vs_beta_index"] == pytest.approx(0.3333333 - 1.2 * 0.02)
    assert f["days_unchanged"] == 0
    assert f["pct_outside_52w"] == pytest.approx((160 - 120) / 120)
    assert f["vendor_disagreement_bp"] == pytest.approx(125.0)  # |160 - 158| / 160 x 10,000
    assert f["ret_z_own"] > 10  # a 33% day against ~1% volatility


def test_price_unchanged_days_and_inside_range() -> None:
    h = PriceHistory(
        closes=[Decimal(90), Decimal(110), Decimal(100), Decimal(100), Decimal(100)],
        returns=[0.0, 0.2222, -0.0909, 0.0, 0.0],
        secondary_close=None,
        ca_today=True,
    )
    f = price_features(h, sector_median=None, beta=None, index_return=None)
    assert f["days_unchanged"] == 2
    assert f["pct_outside_52w"] == 0.0
    assert f["vendor_disagreement_bp"] is None
    assert f["ret_vs_sector"] is None and f["ret_vs_beta_index"] is None
    assert f["ca_flag"] is True


# ---- borrower features (step 5)


def fin(period: date, debt: int, ebitda: int, revenue: int = 100) -> Financials:
    return Financials(
        period_end=period,
        total_debt=Decimal(debt),
        ebitda_ltm=Decimal(ebitda),
        interest_expense=Decimal(20),
        cash=Decimal(10),
        revenue=Decimal(revenue),
        leverage_limit=Decimal("5.00"),
        interest_cover_limit=None,
    )


def test_covenant_headroom_matches_the_doc_example() -> None:
    """Debt 250m, EBITDA 55m, limit 5.00x: leverage 4.5455x, headroom (5 - 4.5455) / 5 = 0.0909."""
    history = [
        fin(date(2025, 3, 31), 240, 60, 80),
        fin(date(2025, 12, 31), 245, 57),
        fin(date(2026, 3, 31), 250, 55, 100),
    ]
    f = borrower_features(history, principal=None, rate_change=None)
    assert round(f["covenant_headroom_pct"], 4) == 0.0909
    assert f["leverage"] == pytest.approx(250 / 55)
    assert f["leverage_trend_qoq"] == pytest.approx(250 / 55 - 245 / 57)
    assert f["interest_coverage"] == pytest.approx(55 / 20)
    assert f["liquidity_months"] == pytest.approx(10 / (20 / 12))
    assert f["revenue_growth_yoy"] == pytest.approx(100 / 80 - 1)
    assert f["rate_reset_interest_delta"] is None


def test_rate_reset_delta_scales_by_ebitda() -> None:
    f = borrower_features(
        [fin(date(2026, 3, 31), 250, 55)], principal=Decimal(500000), rate_change=Decimal("0.01")
    )
    assert f["rate_reset_interest_delta"] == pytest.approx(5000 / 55)
    assert f["leverage_trend_qoq"] is None and f["revenue_growth_yoy"] is None


# ---- labels (step 6)


def test_three_golden_breaks_get_their_labels() -> None:
    """Deep dive §2 / step 6: Stock A TIMING, Stock B MISSED_CORP_ACTION, dividend cash TIMING."""
    a = brk(break_id="a", security_id="SEC-A", account_id="ACC1", rule_cause_hint="TIMING")
    b = brk(break_id="b", security_id="SEC-B", account_id="ACC1")
    cash = brk(break_id="c", recon_type="CASH_BALANCE", security_id=None, rule_cause_hint="TIMING")
    faults = [Fault(D, "PB_SPLIT_NOT_APPLIED", "ACC1|SEC-B")]
    labels = {r.break_id: r for r in label_breaks([a, b, cash], faults, analyst={})}
    assert labels["a"].label == "TIMING" and labels["a"].label_source == "TIMING_RULE"
    assert labels["b"].label == "MISSED_CORP_ACTION" and labels["b"].label_source == "SIM_FAULT"
    assert labels["c"].label == "TIMING"
    assert labels["b"].label_known_from == K  # known once that day's recon is in, at k(D)


def test_fault_types_map_to_classes_and_unexplained_breaks_get_no_label() -> None:
    rows = [brk(break_id=f"x{i}", security_id=f"S{i}") for i in range(4)]
    faults = [
        Fault(D, "PB_QTY_MISMATCH", "ACC1|S0"),
        Fault(D, "PB_PRICE_MISMATCH", "ACC1|S1"),
        Fault(D, "PB_MISSING_POSITION", "ACC1|S2"),
    ]
    labels = {r.break_id: r.label for r in label_breaks(rows, faults, analyst={})}
    assert labels == {"x0": "BOOKING_ERROR", "x1": "PRICE_SOURCE", "x2": "BOOKING_ERROR"}


def test_analyst_code_carries_its_own_time() -> None:
    t = datetime(2026, 3, 17, 6, 0, tzinfo=UTC)
    (row,) = label_breaks([brk()], [], analyst={"b1": ("FEE_ACCRUAL", t)})
    assert (row.label, row.label_source, row.label_known_from) == ("FEE_ACCRUAL", "ANALYST", t)


def test_borrower_breach_label_looks_two_quarters_forward() -> None:
    from tessera_features.labels import borrower_label

    t1, t2 = datetime(2026, 5, 10, tzinfo=UTC), datetime(2026, 8, 12, tzinfo=UTC)
    qs = [(date(2026, 3, 31), dec("0.10"), t1), (date(2026, 6, 30), dec("-0.02"), t2)]
    assert borrower_label(date(2026, 3, 16), qs) == (True, t2)  # Q2 breaches: known 12 Aug
    assert borrower_label(date(2026, 7, 1), qs) == (False, None)  # window still open, no breach
    assert borrower_label(date(2025, 12, 31), qs[:1]) == (False, None)  # Q2 not reported yet
    assert borrower_label(
        date(2025, 9, 30),
        [(date(2025, 12, 31), dec("0.1"), t1), (date(2026, 3, 31), dec("0.1"), t1)],
    ) == (False, t1)


def dec(s: str) -> Decimal:
    return Decimal(s)


def test_encoder_follows_the_feature_set() -> None:
    from tessera_features.encode import encode, feature_names

    names = feature_names("break_fs_v1")
    row = {"log_abs_amount": 1.5, "qty_ratio": None, "ca_within_3d": True, "break_kind": "PRICE",
           "security_type": "BOND", "counterparty_id": "PB-ALPHA"}  # fmt: skip
    x = dict(zip(names, encode(row, "break_fs_v1"), strict=True))
    assert x["log_abs_amount"] == 1.5 and math.isnan(x["qty_ratio"])
    assert x["ca_within_3d"] == 1.0 and x["existed_yesterday"] == 0.0
    assert x["break_kind=PRICE"] == 1.0 and x["break_kind=OTHER"] == 0.0
    assert x["security_type=OTHER"] == 1.0  # an unseen value goes to OTHER, never an error
    assert len(names) == 7 + 3 + 6 + 4 + 3


def test_tick_return_z_reproduces_the_eod_feature_at_the_close() -> None:
    """P09 step 12 (unit parity): a tick at the official close equals the EOD ret_z_own."""
    from hypothesis import given
    from hypothesis import strategies as st

    from tessera_features.price_features import tick_return_z

    @given(prev=st.floats(1, 5000), ret=st.floats(-0.3, 0.3), vol=st.floats(0.001, 0.2))
    def check(prev: float, ret: float, vol: float) -> None:
        close = prev * (1 + ret)
        assert tick_return_z(close, prev, vol) == pytest.approx(ret / vol, rel=1e-9, abs=1e-9)

    check()
    assert math.isnan(tick_return_z(100.0, 0.0, 0.01))

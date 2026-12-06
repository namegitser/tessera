"""P05 steps 13-15: the reconciliation engine's rules, from the phase doc's worked examples.

Expected values are the doc's own (worked examples 1-3, deep dive §8 and §10 tables), not computed
by the code under test. No Spark: the engine is plain Decimal.
"""

from dataclasses import replace
from datetime import date
from decimal import Decimal
from pathlib import Path

from hypothesis import given
from hypothesis import strategies as st

from spark_jobs.engines.recon.cash import CashBalance, Movement, match_balances, match_movements
from spark_jobs.engines.recon.cause_hints import (
    SplitAction,
    UnsettledTrade,
    split_hint,
    timing_hint,
)
from spark_jobs.engines.recon.model import load_tolerances
from spark_jobs.engines.recon.positions import Holding, classify, match_positions
from spark_jobs.engines.recon.transactions import BrokerTxn, FundTrade, match_transactions

TOL = load_tolerances(Path(__file__).resolve().parents[3] / "config" / "recon" / "tolerances.yaml")
EQ = TOL.for_class(None)
D = date(2026, 3, 16)
USD = {"USD": Decimal(1), "INR": Decimal("84.50")}
Dec = Decimal


def pb(security: str, qty: str, price: str, ccy: str = "USD", resolved: bool = True) -> Holding:
    return Holding(
        "PB-ALPHA",
        "PBA-TSR-USLS",
        "TSR-USLS",
        security if resolved else None,
        f"CUSIP:{security}",
        Dec(qty),
        Dec(price),
        ccy,
    )


# --- deep dive §8 tolerance table -------------------------------------------------------------


def test_one_cent_on_115_matches() -> None:
    assert classify(pb("A", "1200", "115.00"), pb("A", "1200", "115.01"), EQ, Dec(1)) is None


def test_two_cents_on_115_is_a_price_break() -> None:
    b = classify(pb("A", "1200", "115.00"), pb("A", "1200", "115.02"), EQ, Dec(1))
    assert b is not None and b.break_type == "PRICE"
    assert b.diff_local == Dec("-24.00")


def test_inr_price_break_converts_once_to_usd() -> None:
    # Worked example 3: INR 1,010 vs 1,011 on 2,000 shares at USD/INR 84.50 -> -23.67 USD.
    i = Holding(
        "CUST-BHARAT", "TSRINEQ00001", "TSR-INEQ", "C", "ISIN:C", Dec(2000), Dec("1010.00"), "INR"
    )
    e = Holding(
        "CUST-BHARAT", "TSRINEQ00001", "TSR-INEQ", "C", "ISIN:C", Dec(2000), Dec("1011.00"), "INR"
    )
    b = classify(i, e, EQ, USD["INR"])
    assert b is not None and b.break_type == "PRICE"
    assert (b.qty_effect_local, b.price_effect_local) == (Dec(0), Dec("-2000.00"))
    assert b.diff_base == Dec("-23.67")


def test_quantity_wins_over_price_and_effects_add_up() -> None:
    b = classify(pb("B", "-1000", "23.50"), pb("B", "-500", "23.50"), EQ, Dec(1))
    assert b is not None and b.break_type == "QUANTITY"
    assert (b.qty_effect_local, b.price_effect_local, b.diff_base) == (
        Dec("-11750.00"),
        Dec(0),
        Dec("-11750.00"),
    )


def test_one_sided_and_unmapped() -> None:
    assert classify(pb("A", "10", "1"), None, EQ, Dec(1)).break_type == "INTERNAL_ONLY"  # type: ignore[union-attr]
    assert classify(None, pb("A", "10", "1"), EQ, Dec(1)).break_type == "EXTERNAL_ONLY"  # type: ignore[union-attr]
    unmapped = classify(None, pb("Z", "10", "1", resolved=False), EQ, Dec(1))
    assert (
        unmapped is not None and unmapped.break_type == "UNMAPPED" and unmapped.security_id is None
    )


money = st.decimals(min_value=Dec("0.01"), max_value=Dec("100000"), places=2)
qty = st.integers(min_value=-100_000, max_value=100_000).map(Dec)


@given(qty, qty, money, money)
def test_effects_always_sum_to_the_difference(
    qf: Decimal, qe: Decimal, pf: Decimal, pe: Decimal
) -> None:
    b = classify(pb("A", str(qf), str(pf)), pb("A", str(qe), str(pe)), EQ, Dec(1))
    if b is not None and b.qty_effect_local is not None and b.price_effect_local is not None:
        assert b.qty_effect_local + b.price_effect_local == b.diff_local  # exact, no rounding


@given(qty.filter(lambda q: q != 0), st.integers(min_value=1, max_value=10_000).map(Dec))
def test_any_quantity_delta_is_exactly_one_quantity_break(delta: Decimal, base: Decimal) -> None:
    breaks = match_positions(
        [pb("A", str(base), "10.00")], [pb("A", str(base + delta), "10.00")], TOL, USD, D
    )
    assert [b.break_type for b in breaks] == ["QUANTITY"]


# --- deep dive §9 cause hints -----------------------------------------------------------------


def test_timing_needs_an_exact_sum() -> None:
    buy = UnsettledTrade("T1", Dec(200), D, date(2026, 3, 17))
    assert timing_hint(Dec(200), [buy], D) == (
        "TIMING",
        {"trade_ids": ["T1"], "settle_dates": ["2026-03-17"]},
    )
    assert timing_hint(Dec(199), [buy], D) is None
    assert timing_hint(Dec(200), [buy], date(2026, 3, 17)) is None  # settled: no longer timing


def test_split_ratio_hint_both_directions() -> None:
    split = SplitAction("CA-B", Dec(2), Dec(1), D)
    hint = split_hint(Dec(-1000), Dec(-500), [split], D, 3)
    assert hint is not None and hint[0] == "MISSED_CORP_ACTION"
    assert (hint[1]["ratio"], hint[1]["missed_by"]) == ("2.000", "COUNTERPARTY")
    reverse = SplitAction("CA-R", Dec(1), Dec(10), D)  # 1-for-10: 1,005 -> 100 + cash in lieu
    hint = split_hint(Dec(100), Dec(1005), [reverse], D, 3)
    assert hint is not None and hint[1]["missed_by"] == "COUNTERPARTY"
    assert (
        split_hint(
            Dec(-1000), Dec(-500), [SplitAction("old", Dec(2), Dec(1), date(2026, 3, 9))], D, 3
        )
        is None
    )


# --- deep dive §10 transactions ---------------------------------------------------------------


def fund(tid: str, q: str, p: str, comm: str = "0", side: str = "BUY") -> FundTrade:
    return FundTrade(
        tid, "PB-ALPHA", "PBA-TSR-USLS", "TSR-USLS", "A", side, Dec(q), Dec(p), Dec(comm), D, "USD"
    )


def broker(ref: str, q: str, p: str, client_ref: str | None = None, comm: str = "0") -> BrokerTxn:
    net = Dec(q) * Dec(p) + Dec(comm)
    return BrokerTxn(
        ref,
        client_ref,
        "PB-ALPHA",
        "PBA-TSR-USLS",
        "TSR-USLS",
        "A",
        "BUY",
        Dec(q),
        Dec(p),
        Dec(comm),
        D,
        "USD",
        net,
    )


def test_exact_id_match() -> None:
    matches, breaks = match_transactions(
        [fund("T1", "200", "112.00", "20")],
        [broker("PBA-1", "200", "112.00", "T1", "20")],
        EQ,
        12,
        USD,
    )
    assert [(m.trade_ids, m.tier) for m in matches] == [(("T1",), "ID")] and breaks == []


def test_two_executions_match_one_broker_row_at_vwap() -> None:
    # 120 @ 111.95 + 80 @ 112.075 -> VWAP 112.00 (deep dive §10).
    matches, breaks = match_transactions(
        [fund("E1", "120", "111.95"), fund("E2", "80", "112.075")],
        [broker("PBA-9", "200", "112.00")],
        EQ,
        12,
        USD,
    )
    assert [(m.trade_ids, m.tier) for m in matches] == [
        (("E1", "E2"), "MANY_TO_ONE")
    ] and breaks == []


def test_rounded_vwap_still_matches() -> None:
    # 100 @ 112.01 + 50 @ 112.00 = 112.00666...; the broker reports 112.0067.
    matches, _ = match_transactions(
        [fund("E1", "100", "112.01"), fund("E2", "50", "112.00")],
        [broker("PBA-9", "150", "112.0067")],
        EQ,
        12,
        USD,
    )
    assert [m.tier for m in matches] == ["MANY_TO_ONE"]


def test_tied_candidates_with_different_economics_are_ambiguous() -> None:
    matches, breaks = match_transactions(
        [fund("E1", "100", "112.01"), fund("E2", "100", "111.99")],
        [broker("PBA-9", "100", "112.00")],
        EQ,
        12,
        USD,
    )
    assert matches == []
    assert [(b.break_type, b.rule_evidence["trade_ids"]) for b in breaks] == [
        ("AMBIGUOUS", ["E1", "E2"])
    ]


def test_identical_fills_pair_deterministically() -> None:
    matches, breaks = match_transactions(
        [fund("E2", "100", "112.00"), fund("E1", "100", "112.00")],
        [broker("PBA-1", "100", "112.00"), broker("PBA-2", "100", "112.00")],
        EQ,
        12,
        USD,
    )
    assert [(m.trade_ids, m.broker_ref) for m in matches] == [
        (("E1",), "PBA-1"),
        (("E2",), "PBA-2"),
    ] and breaks == []


def test_thirteen_candidates_exceed_the_subset_cap() -> None:
    fills = [fund(f"E{i:02d}", "10", "112.00") for i in range(13)]
    _, breaks = match_transactions(fills, [broker("PBA-9", "25", "112.00")], EQ, 12, USD)
    assert [b.break_type for b in breaks] == ["AMBIGUOUS"]


# --- deep dive §10 cash -----------------------------------------------------------------------


def test_cash_movement_tiers() -> None:
    def mv(mid: str, amount: str, vd: date, ref: str = "") -> Movement:
        return Movement(mid, "PB-ALPHA", "PBA-TSR-USLS", "TSR-USLS", "USD", Dec(amount), vd, ref)

    fund_side = [mv("F1", "100.00", D, "SETTLE-1"), mv("F2", "250.00", D), mv("F3", "75.00", D)]
    broker_side = [
        mv("B1", "100.00", date(2026, 3, 13), "SETTLE-1"),
        mv("B2", "250.00", D),
        mv("B3", "75.00", date(2026, 3, 18)),
    ]
    matches, breaks = match_movements(fund_side, broker_side, 2, USD, D)
    assert [(m.internal_id, m.tier) for m in matches] == [
        ("F1", "REFERENCE"),
        ("F2", "EXACT"),
        ("F3", "MATCHED_DATE_TOLERANCE"),
    ]
    assert breaks == []


# --- worked example 2: the golden day ---------------------------------------------------------


def test_golden_day_three_breaks() -> None:
    internal = [pb("A", "1200", "115.00"), pb("B", "-1000", "23.50")]
    external = [pb("A", "1000", "115.00"), pb("B", "-500", "23.50")]
    unsettled: dict[tuple[str | None, str], list[UnsettledTrade]] = {
        ("TSR-USLS", "A"): [UnsettledTrade("T-20260316-0001", Dec(200), D, date(2026, 3, 17))]
    }
    splits = {"B": [SplitAction("CA-B-SPLIT", Dec(2), Dec(1), D)]}
    positions = match_positions(internal, external, TOL, USD, D, unsettled, splits)

    balance = CashBalance("PB-ALPHA", "PBA-TSR-USLS", "TSR-USLS", "USD", Dec("1000000.00"))
    balances = match_balances([balance], [balance], TOL.cash_balance_abs_base, USD)
    dividend = Movement(
        "DIV-A", "PB-ALPHA", "PBA-TSR-USLS", "TSR-USLS", "USD", Dec("500.00"), date(2026, 3, 20), ""
    )
    _, movements = match_movements([dividend], [], TOL.movement_window_bd, USD, D)
    trades, txn_breaks = match_transactions(
        [fund("T-20260316-0001", "200", "112.00", "20")],
        [broker("PBA-889201", "200", "112.00", "T-20260316-0001", "20")],
        EQ,
        TOL.subset_cap,
        USD,
    )

    breaks = positions + balances + movements + txn_breaks
    assert [(b.recon_type, b.break_type, b.rule_cause_hint, b.diff_base) for b in breaks] == [
        ("POSITION", "QUANTITY", "TIMING", Dec("23000.00")),  # B1
        ("POSITION", "QUANTITY", "MISSED_CORP_ACTION", Dec("-11750.00")),  # B2
        ("CASH_MOVEMENT", "INTERNAL_ONLY", "TIMING", Dec("500.00")),  # B3
    ]
    assert positions[0].internal_qty - positions[0].external_qty == Dec(200)  # type: ignore[operator]
    assert positions[1].rule_evidence["ratio"] == "2.000"
    assert len(trades) == 1  # the trade matches by ID


def test_an_orders_executions_group_exactly_before_any_subset_search() -> None:
    # Two orders in one block, each 100 shares: the order_id decides, not a VWAP guess.
    def f(tid: str, q: str, p: str, order: str) -> FundTrade:
        return replace(fund(tid, q, p), order_id=order)

    fills = [
        f("E1", "60", "112.00", "O1"),
        f("E2", "40", "112.00", "O1"),
        f("E3", "60", "112.00", "O2"),
        f("E4", "40", "112.00", "O2"),
    ]
    matches, breaks = match_transactions(fills, [broker("PBA-9", "100", "112.00")], EQ, 12, USD)
    assert [(m.trade_ids, m.tier) for m in matches] == [(("E1", "E2"), "ORDER")]
    assert sorted(b.rule_evidence["trade_ids"][0] for b in breaks) == [
        "E3",
        "E4",
    ]  # unmatched fills


def test_a_custodian_is_not_reconciled_on_trades_or_movements() -> None:
    # Found in the live run: 59 one-sided TRANSACTION breaks against CUST-BHARAT, which sends a
    # statement (holdings + balances), never trades.
    from spark_jobs.engines.recon.run_recon import (
        MOVEMENT_COUNTERPARTIES,
        TXN_COUNTERPARTIES,
        Inputs,
        reconcile,
    )

    assert TXN_COUNTERPARTIES == MOVEMENT_COUNTERPARTIES == frozenset({"PB-ALPHA"})
    holding = Holding(
        "CUST-BHARAT", "TSRINEQ00001", "TSR-INEQ", "C", "ISIN:C", Dec(10), Dec(1), "INR"
    )
    trade = FundTrade(
        "T9",
        "CUST-BHARAT",
        "TSRINEQ00001",
        "TSR-INEQ",
        "C",
        "BUY",
        Dec(10),
        Dec(1),
        Dec(0),
        D,
        "INR",
    )
    dividend = Movement("DIV", "CUST-BHARAT", "TSRINEQ00001", "TSR-INEQ", "INR", Dec(5), D, "")
    inputs = Inputs(
        fx=USD,
        internal_positions=[holding],
        external_positions=[holding],
        fund_trades=[trade],
        internal_movements=[dividend],
    )
    assert reconcile(inputs, TOL, D) == []

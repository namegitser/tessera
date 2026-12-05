"""Spec for the corporate actions engine (P03 steps 6 and 8; deep dive §4). Written first.

Agent-built: the pre-registered comparison task for the hand-built tax-lot engine (decision #30).
"""

from datetime import date
from decimal import Decimal

from hypothesis import given
from hypothesis import strategies as st

from spark_jobs.engines.core.corp_actions import (
    Action,
    adjust,
    apply_split,
    dividend_entitlement,
)
from spark_jobs.engines.core.lots import Lot
from spark_jobs.engines.core.money import book

D = Decimal
DAY0, DAY1 = date(2026, 3, 13), date(2026, 3, 16)


def split(num: str, den: str, **kw: object) -> Action:
    return Action(ca_id="CA-1", action_type="SPLIT", ratio_num=D(num), ratio_den=D(den), **kw)  # type: ignore[arg-type]


def test_split_short_500_at_50_becomes_1000_at_25() -> None:
    lots = [Lot("B-OPEN", DAY0, D(-500), D(50))]

    (lot,) = apply_split(lots, D(2), D(1))

    assert (lot.quantity, lot.unit_cost, lot.open_date) == (D(-1000), D(25), DAY0)
    assert lot.quantity * lot.unit_cost == D(-25000)  # total cost unchanged: no value entry


def test_reverse_split_cash_in_lieu_19() -> None:
    lots = [Lot("L1", DAY0, D(1005), D("4.00"))]  # total cost 4,020.00

    result = adjust(lots, [split("1", "10", cash_in_lieu_price=D("38.00"))], "FIFO")

    (lot,) = result.lots
    assert (lot.quantity, lot.unit_cost) == (D(100), D("40.00"))  # 100.5 -> 100 kept
    (cil,) = result.entitlements
    assert (cil.kind, cil.amount, cil.realised) == ("CASH_IN_LIEU", D("19.00"), D("-1.00"))


def test_reverse_split_without_price_is_unapplied() -> None:
    lots = [Lot("L1", DAY0, D(1005), D("4.00"))]

    result = adjust(lots, [split("1", "10")], "FIFO")

    assert result.lots == lots and result.unapplied == [("CA-1", "no price for cash in lieu")]


def test_dividend_entitlement_uses_prior_close_position() -> None:
    """Part 22: 1,000 held into the ex-date are entitled; the 200 bought on Day 1 are not."""
    prior_close = [Lot("A-OLD", DAY0, D(1000), D(100))]
    dividend = Action("CA-2", "DIVIDEND", cash_amount=D("0.50"))

    result = adjust(prior_close, [dividend], "FIFO")

    (ent,) = result.entitlements
    assert (ent.kind, ent.amount) == ("DIVIDEND_RECEIVABLE", D("500.00"))
    assert result.lots == prior_close  # a cash dividend changes no lot


def test_manufactured_dividend_on_short_is_payable_500() -> None:
    (ent,) = dividend_entitlement(D(-1000), D("0.50"))

    assert (ent.kind, ent.amount) == ("MANUFACTURED_DIVIDEND_PAYABLE", D("-500.00"))  # expense


def test_bonus_issue_spreads_cost() -> None:
    lots = [Lot("L1", DAY0, D(100), D(30))]  # total cost 3,000.00
    bonus = Action("CA-3", "BONUS", ratio_num=D(2), ratio_den=D(1))  # 1-for-1: 2 shares per 1

    (lot,) = adjust(lots, [bonus], "FIFO").lots

    assert (lot.quantity, lot.unit_cost) == (D(200), D(15))


def test_cash_merger_closes_lots() -> None:
    lots = [Lot("L1", DAY0, D(60), D(20)), Lot("L2", DAY1, D(40), D(25))]  # cost 2,200
    merger = Action("CA-4", "CASH_MERGER", cash_amount=D("30.00"))

    result = adjust(lots, [merger], "FIFO")

    assert result.lots == []
    (ent,) = result.entitlements
    assert (ent.kind, ent.amount, ent.realised) == ("MERGER_PROCEEDS", D("3000.00"), D("800.00"))


def test_missing_ratio_goes_to_unapplied() -> None:
    lots = [Lot("L1", DAY0, D(100), D(10))]
    broken = Action("CA-5", "SPLIT", ratio_num=None, ratio_den=None)

    result = adjust(lots, [broken], "FIFO")

    assert result.lots == lots and result.unapplied == [("CA-5", "missing split ratio")]


def test_unknown_action_type_is_unapplied() -> None:
    result = adjust([Lot("L1", DAY0, D(1), D(1))], [Action("CA-6", "SPINOFF")], "FIFO")

    assert result.unapplied == [("CA-6", "unsupported action type SPINOFF")]


def test_ca_rerun_applies_nothing_twice() -> None:
    """Same opening snapshot + same actions -> same result, however often it runs (P03 §4)."""
    lots = [Lot("B-OPEN", DAY0, D(-500), D(50))]
    actions = [split("2", "1")]

    assert adjust(lots, actions, "FIFO") == adjust(lots, actions, "FIFO")


# ---- properties (step 8) ------------------------------------------------------------------------


@given(
    st.lists(st.tuples(st.integers(1, 10_000), st.integers(1, 100_000)), min_size=1, max_size=5),
    st.integers(1, 10),
    st.integers(1, 10),
)
def test_cost_basis_invariant_under_any_forward_split(
    lots_in: list[tuple[int, int]], num: int, den: int
) -> None:
    """For a forward split (num >= den) the booked total cost never changes."""
    num, den = max(num, den), min(num, den)
    lots = [Lot(f"L{i}", DAY0, D(q), D(c) / 100) for i, (q, c) in enumerate(lots_in)]

    adjusted = apply_split(lots, D(num), D(den))

    before = book(sum((lot.quantity * lot.unit_cost for lot in lots), D(0)))
    after = book(sum((lot.quantity * lot.unit_cost for lot in adjusted), D(0)))
    assert before == after


@given(
    st.lists(st.tuples(st.integers(1, 5000), st.integers(100, 10_000)), min_size=1, max_size=4),
    st.integers(1, 10),
    st.integers(100, 10_000),
)
def test_reverse_split_cost_kept_plus_fraction_cost_is_original(
    lots_in: list[tuple[int, int]], den: int, price_cents: int
) -> None:
    """Cash in lieu: cost of shares kept + cost of the fraction sold = original booked cost."""
    lots = [Lot(f"L{i}", DAY0, D(q), D(c) / 100) for i, (q, c) in enumerate(lots_in)]
    action = split("1", str(den + 1), cash_in_lieu_price=D(price_cents) / 100)

    result = adjust(lots, [action], "FIFO")

    kept = sum((lot.quantity * lot.unit_cost for lot in result.lots), D(0))
    fraction_cost = sum((e.amount - e.realised for e in result.entitlements), D(0))
    original = sum((lot.quantity * lot.unit_cost for lot in lots), D(0))
    assert book(kept + fraction_cost) == book(original)


@given(st.integers(1, 1_000_000), st.integers(1, 10_000))
def test_long_and_equal_short_dividends_offset(quantity: int, cents: int) -> None:
    (long_side,) = dividend_entitlement(D(quantity), D(cents) / 100)
    (short_side,) = dividend_entitlement(D(-quantity), D(cents) / 100)

    assert long_side.amount + short_side.amount == 0
    assert long_side.kind == "DIVIDEND_RECEIVABLE"
    assert short_side.kind == "MANUFACTURED_DIVIDEND_PAYABLE"

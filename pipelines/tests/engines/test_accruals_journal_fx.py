"""Spec for day count, accruals, FX translation and the journal (P03 steps 10, 12). Written first.
Numbers from Domain Doc Parts 9-10, 12, 22 and P03 §5-§7."""

from datetime import date
from decimal import Decimal, localcontext

from hypothesis import given
from hypothesis import strategies as st

from spark_jobs.engines.core.accruals import (
    act360,
    borrow_fee,
    cumulative_bookings,
    debit_interest,
    pik_capitalisation,
)
from spark_jobs.engines.core.daycount import accrual_days, next_business_day
from spark_jobs.engines.core.fx import fx_split, to_base
from spark_jobs.engines.core.journal import (
    Entry,
    balanced,
    buy_entry,
    dividend_entry,
    entry,
    mtm_entries,
    net_assets,
)
from spark_jobs.engines.core.money import book
from tessera_core.money import MONEY_CONTEXT

D = Decimal
HOLIDAYS = {date(2026, 4, 3)}  # Good Friday (XNYS)


# ---- day count ----------------------------------------------------------------------------------


def test_monday_accrues_one_day_friday_three() -> None:
    assert accrual_days(date(2026, 3, 16), HOLIDAYS) == 1  # Monday
    assert accrual_days(date(2026, 3, 20), HOLIDAYS) == 3  # Friday: Fri, Sat, Sun
    assert accrual_days(date(2026, 4, 2), HOLIDAYS) == 4  # Thursday before Good Friday
    assert next_business_day(date(2026, 4, 2), HOLIDAYS) == date(2026, 4, 6)


def test_act360_one_day_156_94() -> None:
    assert book(act360(D(500000), D("0.1130"), 1)) == D("156.94")


def test_act360_quarter_cumulative_14281_94() -> None:
    """91 one-day bookings by the cumulative method sum to the notice's 14,281.94, not 14,281.54."""
    daily = act360(D(500000), D("0.1130"), 1)

    bookings = cumulative_bookings([daily] * 91)

    assert sum(bookings) == D("14281.94")
    assert bookings[:3] == [D("156.94"), D("156.95"), D("156.94")]
    assert book(daily) * 91 == D("14281.54")  # what rounding every day would give


def test_pik_capitalises_2527_78() -> None:
    principal, receivable = pik_capitalisation(D(500000), [act360(D(500000), D("0.02"), 1)] * 91)

    assert receivable == D("2527.78") and principal == D("502527.78")
    assert book(act360(principal, D("0.1130"), 1)) == D("157.74")


def test_borrow_fee_0_33_on_prior_close() -> None:
    assert book(borrow_fee(D(-24000), D("0.005"), 1)) == D("0.33")  # prior close MV, not 23,500


def test_debit_interest_161_11() -> None:
    assert book(debit_interest(D(-1000000), D("0.058"), 1)) == D("161.11")
    assert debit_interest(D(1000000), D("0.058"), 1) == 0  # positive cash accrues nothing


# ---- FX -----------------------------------------------------------------------------------------


def test_fx_translation_23905_33() -> None:
    assert book(to_base(D(2000) * D(1010), D("84.50"))) == D("23905.33")
    price, fx = fx_split(D(2000), D(1000), D(1010), D("84.00"), D("84.50"))
    assert (book(price), book(fx)) == (D("238.10"), D("-142.29"))


@given(st.integers(1, 10**6), st.integers(1, 10**5), st.integers(1, 10**5),
       st.integers(5000, 9000), st.integers(5000, 9000))  # fmt: skip
def test_fx_split_has_no_cross_term(q: int, p0: int, p1: int, r0: int, r1: int) -> None:
    """Price effect + FX effect = the whole change in base value, exactly (P03 §7 identity)."""
    rate0, rate1 = D(r0) / 100, D(r1) / 100
    price, fx = fx_split(D(q), D(p0), D(p1), rate0, rate1)
    with localcontext(MONEY_CONTEXT):  # the spec's own arithmetic at 38 digits too
        change = to_base(D(q) * D(p1), rate1) - to_base(D(q) * D(p0), rate0)
        gap = abs(price + fx - change)
    # 1/rate and X1 - X0 lose a few of the 38 digits to cancellation: equal to ~30 significant
    # digits, still 20+ digits beyond a cent.
    assert gap <= (abs(price) + abs(fx) + abs(change)) * D("1e-24") + D("1e-24")


# ---- journal ------------------------------------------------------------------------------------


def _part22_day1() -> list[Entry]:
    """P03 §5: the Day 1 journal of Part 22."""
    return [
        buy_entry("E1", D("22420.00")),
        dividend_entry("E2", D("500.00")),
        entry("E3", "LOAN_INTEREST", [("1200", D("156.94"))], [("4010", D("156.94"))]),
        entry("E4", "BORROW_FEE", [("5020", D("0.33"))], [("2120", D("0.33"))]),
        entry("E5", "MGMT_FEE", [("5000", D("66.16"))], [("2100", D("66.16"))]),
        *mtm_entries("E6", "A", price_change=D("5580.00"), fx_change=D(0), short=False),
        *mtm_entries("E7", "B", price_change=D("500.00"), fx_change=D(0), short=True),
        *mtm_entries("E8", "C", price_change=D("238.10"), fx_change=D("-142.29"), short=False),
    ]


def test_journal_entries_balance() -> None:
    assert all(balanced(e) for e in _part22_day1())


def test_day1_income_minus_expense_is_the_nav_change() -> None:
    """Income - expenses = 6,766.26 = the NAV change (no subscriptions today)."""
    income = sum(
        (
            line.credit - line.debit
            for e in _part22_day1()
            for line in e.lines
            if line.account[0] in "45"
        ),  # fmt: skip
        D(0),
    )
    assert income == D("6766.26")


def test_net_assets_from_the_ledger_part22() -> None:
    """Day 0 balances + the Day 1 journal = 1,616,575.78 (P03 §5 balance-sheet route)."""
    # Day 0 (debit minus credit): cash 1,000,000; at cost A 100,000 + C 22,891.57 + loan 500,000;
    # unrealised A 10,000 + C 917.95; short B: proceeds 25,000 less 1,000 unrealised = -24,000.
    opening = {"1000": D("1000000.00"), "1100": D("622891.57"), "1150": D("10917.95"),
               "2050": D("-24000.00")}  # fmt: skip
    assert sum(opening.values()) == D("1609809.52")

    assert net_assets(opening, _part22_day1()) == D("1616575.78")


def test_an_entry_with_one_sided_lines_is_not_balanced() -> None:
    assert not balanced(entry("X", "BAD", [("1100", D("10.00"))], [("2000", D("9.99"))]))


@given(st.lists(st.tuples(st.sampled_from(["buy", "dividend", "mtm_long", "mtm_short"]),
                          st.integers(-10**7, 10**7)), max_size=20))  # fmt: skip
def test_any_event_sequence_balances(events: list[tuple[str, int]]) -> None:
    entries: list[Entry] = []
    for i, (kind, cents) in enumerate(events):
        amount = D(cents) / 100
        if kind == "buy" and amount > 0:
            entries.append(buy_entry(f"E{i}", amount))
        elif kind == "dividend":
            entries.append(dividend_entry(f"E{i}", amount))
        elif kind.startswith("mtm"):
            entries += mtm_entries(f"E{i}", "S", amount, D(0), short=kind == "mtm_short")
    assert all(balanced(e) for e in entries)


def test_posting_plugs_the_realised_gain() -> None:
    """Sell: proceeds 1,230 in, cost 1,000 out -> the plug credits 4100 with a 230 gain."""
    from spark_jobs.engines.core.journal import posting

    e = posting("S1", "SELL", [("1230", D("1230.00")), ("1100", D("-1000.00"))], "4100")

    assert balanced(e)
    lines = {(x.account, x.debit, x.credit) for x in e.lines}
    assert lines == {
        ("1230", D("1230.00"), D(0)),
        ("1100", D(0), D("1000.00")),
        ("4100", D(0), D("230.00")),
    }

"""Spec for the believed book (P05 step 3): what PB-ALPHA thinks the fund holds. Written first.
Golden day = Domain Doc Part 22, business date 2026-03-16."""

from datetime import date
from decimal import Decimal

from broker_files.believed_book import Event, Split, believed_cash, believed_positions

D = Decimal
DAY0, DAY1, DAY2 = date(2026, 3, 13), date(2026, 3, 16), date(2026, 3, 17)
ACCT = "PBA-TSR-USLS"
BASE = {(ACCT, "A"): D(1000), (ACCT, "B"): D(-500)}  # settled holdings at the Day 0 close


def ev(eid: str, tid: str, etype: str, version: int, side: str, qty: str, settle: date) -> Event:
    return Event(
        eid, tid, etype, version, ACCT, "A", side, D(qty), D("112.00"), D("20.00"), DAY1, settle
    )


BUY = [ev("e1", "TR-0100", "NEW", 1, "BUY", "200", DAY2)]
SPLIT_B = [Split("B", D(2), D(1), DAY1)]


def test_stock_a_is_1000_until_the_buy_settles() -> None:
    assert believed_positions(BASE, DAY0, BUY, [], set(), DAY1)[(ACCT, "A")] == D(1000)
    assert believed_positions(BASE, DAY0, BUY, [], set(), DAY2)[(ACCT, "A")] == D(1200)


def test_stock_b_split_applied_or_not() -> None:
    applied = believed_positions(BASE, DAY0, [], SPLIT_B, set(), DAY1)
    not_applied = believed_positions(BASE, DAY0, [], SPLIT_B, {"B"}, DAY1)

    assert applied[(ACCT, "B")] == D(-1000)
    assert not_applied[(ACCT, "B")] == D(-500)  # PB_SPLIT_NOT_APPLIED forced


def test_own_lifecycle_dedups_and_takes_the_latest_version() -> None:
    events = [
        ev("e1", "TR-0100", "NEW", 1, "BUY", "250", DAY1),
        ev("e1", "TR-0100", "NEW", 1, "BUY", "250", DAY1),  # duplicate event
        ev("e2", "TR-0100", "AMEND", 2, "BUY", "200", DAY1),
        ev("e3", "TR-0101", "NEW", 1, "BUY", "50", DAY1),
        ev("e4", "TR-0101", "CANCEL", 2, "BUY", "50", DAY1),
    ]

    pos = believed_positions({}, DAY0, events, [], set(), DAY1)

    assert pos[(ACCT, "A")] == D(200)  # 250 amended to 200; the cancelled 50 is gone


def test_cash_has_no_dividend_on_the_ex_date() -> None:
    """Part 22: the dividend is paid after the business date; the purchase settles tomorrow."""
    cash = believed_cash(
        {ACCT: D("1000000.00")},
        DAY0,
        BUY,
        dividends=[(ACCT, D("500.00"), date(2026, 3, 27))],
        as_of=DAY1,
    )

    assert cash == {ACCT: D("1000000.00")}
    assert believed_cash({ACCT: D("1000000.00")}, DAY0, BUY, [], DAY2) == {ACCT: D("977580.00")}

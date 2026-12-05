"""Spec for the accruals and journal steps (P03 step 11) on Part 22 Day 1, without Spark."""

from datetime import date
from decimal import Decimal
from typing import Any

from spark_jobs.engines.core.journal import balanced
from spark_jobs.engines.run_accruals import financing_accruals, loan_accruals
from spark_jobs.engines.run_journal import build_entries, cash_balances

D = Decimal
DAY1 = date(2026, 3, 16)
LOAN = {
    "loan_id": "L1",
    "book_id": "TSR-PCRD",
    "currency": "USD",
    "principal": "500000",
    "day_count": "ACT/360",
    "pik_rate": "0",
    "rate_resets": [{"period_start": "2026-03-16", "all_in_rate": "0.1130"}],
}


def test_loan_interest_day1_is_156_94_and_cumulative_after() -> None:
    (day1,) = loan_accruals([LOAN], DAY1, set())
    (day2,) = loan_accruals([LOAN], date(2026, 3, 17), set())
    (fri,) = loan_accruals([LOAN], date(2026, 3, 20), set())

    assert (day1["booked_amount"], day1["days"]) == (D("156.94"), 1)
    assert day2["booked_amount"] == D("156.95")  # 313.89 - 156.94: the cumulative method
    assert fri["days"] == 3  # Friday accrues Fri, Sat, Sun


def test_no_accrual_before_the_first_period_or_on_a_holiday() -> None:
    assert loan_accruals([LOAN], date(2026, 3, 13), set()) == []
    assert loan_accruals([LOAN], DAY1, {DAY1}) == []


def test_borrow_fee_on_prior_close_short() -> None:
    short = [{"book_id": "TSR-USLS", "security_id": "B", "currency": "USD", "mv_local": D(-24000)}]

    (fee,) = financing_accruals(DAY1, 1, short, [], D("0.005"), {}, D("0.058"))

    assert (fee["accrual_type"], fee["booked_amount"]) == ("BORROW_FEE", D("0.33"))


def _pos(
    sec: str, qty: str, u: str, ccy: str = "USD", mv: str | None = None, fx: str = "1"
) -> dict[str, Any]:
    return {
        "book_id": "TSR-USLS",
        "security_id": sec,
        "currency": ccy,
        "quantity": D(qty),
        "unrealised_base": D(u),
        "mv_local": D(mv) if mv else None,
        "fx_rate": D(fx),
    }


def test_part22_day1_journal_balances_and_explains_the_nav_change() -> None:
    buy = {
        "trade_id": "TR-0100",
        "book_id": "TSR-USLS",
        "security_id": "A",
        "currency": "USD",
        "side": "BUY",
        "quantity": D(200),
        "price": D(112),
        "commission": D(20),
    }
    dividend = {
        "ca_id": "CA-A",
        "book_id": "TSR-USLS",
        "security_id": "A",
        "currency": "USD",
        "kind": "DIVIDEND_RECEIVABLE",
        "amount": D(500),
        "realised": D(0),
    }
    accruals = [
        {
            "accrual_type": "LOAN_INTEREST",
            "instrument_id": "L1",
            "book_id": "TSR-PCRD",
            "currency": "USD",
            "booked_amount": D("156.94"),
        },
        {
            "accrual_type": "BORROW_FEE",
            "instrument_id": "B",
            "book_id": "TSR-USLS",
            "currency": "USD",
            "booked_amount": D("0.33"),
        },
    ]
    prior = [
        _pos("A", "1000", "10000"),
        _pos("B", "-500", "1000"),
        _pos("C", "2000", "917.95", "INR", "2000000", "84.00"),
    ]
    today = [
        _pos("A", "1200", "15580"),
        _pos("B", "-1000", "1500"),
        _pos("C", "2000", "1013.76", "INR", "2020000", "84.50"),
    ]

    entries = build_entries(
        DAY1, {"USD": D(1), "INR": D("84.50")}, [buy], [], [dividend], accruals, [], today, prior
    )

    assert all(balanced(e) for _, _, e in entries)
    pnl = sum(
        (x.credit - x.debit for _, _, e in entries for x in e.lines if x.account[0] in "45"), D(0)
    )
    assert pnl == D("6832.42")  # 6,766.26 + the 66.16 management fee booked in session 4
    mtm_c = next(e for _, _, e in entries if e.entry_id == "MTM:TSR-USLS:C")
    assert {(x.account, x.debit, x.credit) for x in mtm_c.lines} == {
        ("1150", D("95.81"), D(0)),
        ("4210", D("142.29"), D(0)),
        ("4200", D(0), D("238.10")),
    }


def test_settlement_moves_cash_next_day() -> None:
    buy = {
        "trade_id": "TR-0100",
        "book_id": "TSR-USLS",
        "security_id": "A",
        "currency": "USD",
        "side": "BUY",
        "quantity": D(200),
        "price": D(112),
        "commission": D(20),
    }
    prior = [{"book_id": "TSR-USLS", "currency": "USD", "balance": D("1000000.00")}]

    day1 = cash_balances(DAY1, prior, [], [buy])
    day2 = cash_balances(date(2026, 3, 17), prior, [buy], [])
    entries = build_entries(date(2026, 3, 17), {"USD": D(1)}, [], [], [], [], [buy], [], [])

    assert (day1[0]["balance"], day1[0]["projected_balance"]) == (D("1000000.00"), D("977580.00"))
    assert day2[0]["balance"] == D("977580.00")
    (_, _, settle) = entries[0]
    assert {(x.account, x.debit, x.credit) for x in settle.lines} == {
        ("2000", D("22420.00"), D(0)),
        ("1000", D(0), D("22420.00")),
    }

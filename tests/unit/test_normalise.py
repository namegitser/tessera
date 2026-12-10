"""Extracted strings → schema types, deterministically (found by the first real-model eval)."""

from tessera_core.credit.normalise import normalise


def test_money_rates_dates_ints_from_every_layout() -> None:
    raw = {
        "loan_reference": "LN-PCRD-021",
        "effective_date": "16-Mar-2026",
        "principal": "USD 2,000,000.00",
        "reference_rate_pct": "5.30%",
        "spread_pct": "6.00%",
        "all_in_rate_pct": "Term SOFR + 600 bps (11.30%)",
        "period_start": "March 16, 2026",
        "period_end": "15/06/2026",
        "interest_amount": "US$57,127.78",
        "stated_days": "91",
        "evidence": [],
    }
    n = normalise("RATE_RESET", raw)
    assert n["principal"] == "2000000.00" and n["interest_amount"] == "57127.78"
    assert n["all_in_rate_pct"] == "11.30" and n["reference_rate_pct"] == "5.30"
    assert (n["effective_date"], n["period_start"], n["period_end"]) == (
        "2026-03-16",
        "2026-03-16",
        "2026-06-15",
    )
    assert n["stated_days"] == 91 and n["evidence"] == [] and n["loan_reference"] == "LN-PCRD-021"


def test_idempotent_and_ambiguous_left_for_validation() -> None:
    clean = {
        "principal_repaid": "92000",
        "interest_paid": "99088.89",
        "principal_after": "3908000",
        "effective_date": "2026-01-05",
    }
    assert (
        normalise("REPAYMENT", clean)
        == normalise("REPAYMENT", normalise("REPAYMENT", clean))
        == clean
    )
    assert (
        normalise("REPAYMENT", {"principal_repaid": "92,000 or 93,000"})["principal_repaid"]
        == "92,000 or 93,000"
    )


def test_v0_finds_the_date_inside_a_labelled_quote() -> None:
    from datetime import date

    from tessera_core.credit.validation import parse_date

    assert parse_date("Repayment Date 05-Jan-2026") == date(2026, 1, 5)
    assert parse_date("Capitalisation Date: 05 January 2026") == date(2026, 1, 5)
    assert parse_date("05/01/2026") == date(2026, 1, 5)  # dd/mm: the agent bank's convention
    assert (
        parse_date("from 05-Jan-2026 to 05-Apr-2026") is None
    )  # two dates: ambiguous, a person looks


def test_loan_reference_resolution_whole_word_and_unique() -> None:
    from decimal import Decimal

    from tessera_core.credit.validation import LoanContext, resolve_loan

    a = LoanContext("LN-PCRD-015", "USD", Decimal("1"))
    b = LoanContext("LN-PCRD-01", "USD", Decimal("1"))
    assert resolve_loan("Facility LN-PCRD-015", [a, b]) is a  # label around the id
    assert resolve_loan("LN-PCRD-01", [a, b]) is b  # exact id, not a prefix of the other
    assert resolve_loan("LN-PCRD-015 and LN-PCRD-01", [a, b]) is None  # two loans: a person decides
    assert resolve_loan("LN-PCRD-999", [a, b]) is None

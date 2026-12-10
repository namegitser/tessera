"""Loan-notice simulator (P10 step 1/4): truth matches the document, faults at 3% +- 1 point and
only on stated values, interest from the shared day-count function, deterministic bytes."""

import io
import json
import re
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import pdfplumber
import pytest

from loan_notices import faults, render
from loan_notices.cli import generate
from loan_notices.ground_truth import Loan, Notice, load_loans, notices_for, rate_reset
from tessera_faults import Drawer, load_config

REPO = Path(__file__).resolve().parents[3]
# a committed fixture: the real loan book is DVC-tracked and absent in CI
LOAN_BOOK = Path(__file__).with_name("fixtures") / "loans.csv"
L1 = Loan("L1", Decimal("500000.00"), Decimal("0.0600"), "SOFR")


def text_of(pdf: bytes) -> str:
    with pdfplumber.open(io.BytesIO(pdf)) as doc:
        return "\n".join(page.extract_text() or "" for page in doc.pages)


def test_interest_formula_matches_worked_example_a() -> None:
    t = rate_reset(L1, date(2026, 3, 16), Decimal("0.0530"))
    assert (t["period_end"], t["days"]) == (date(2026, 6, 15), 91)
    assert t["all_in_rate"] == Decimal("0.1130") and t["interest_amount"] == Decimal("14281.94")


@pytest.mark.parametrize("template", [1, 2, 3, 4, 5])
def test_ground_truth_matches_render(template: int) -> None:
    n = Notice(
        "rate_reset", "L1", date(2026, 3, 16), rate_reset(L1, date(2026, 3, 16), Decimal("0.0530"))
    )
    text = text_of(render.pdf(render.markup(n.notice_type, n.stated, template)))
    digits = re.sub(r"[^0-9.]", "", text)
    assert "L1" in text and "14281.94" in digits.replace(",", "")  # in any of the 5 money formats
    assert "11.30%" in text


def test_fault_rate_and_faults_touch_stated_values_only() -> None:
    """10,000 notices, not the doc's 2,000: for this seed the first 2,000 run at 4.04% (+2.7 sd of a
    binomial at n = 2,000, about 0.38 points); the rate converges (3.15% at 10k, 2.92% at 40k). At
    10k the sd is 0.17 points, so 3% +- 1 is a real check, not luck."""
    cfg = load_config(REPO / "config" / "sim" / "faults.yaml")
    loans, faulted, total = load_loans(LOAN_BOOK), 0, 0
    d = date(2026, 1, 1)
    while total < 10_000:
        drawer = Drawer(cfg, d, "loan_notices")
        for n in notices_for(d, loans, Decimal("0.0530"), cfg.seed):
            total += 1
            before = dict(n.true)
            if faults.inject(n, drawer, f"{n.loan_id}|{n.notice_type}"):
                faulted += 1
                field = n.fault["field"]
                assert n.stated[field] != n.true[field] and n.true == before
        d += timedelta(days=1)
    assert abs(faulted / total - 0.03) <= 0.01


def test_same_date_same_bytes_and_truth_is_kept_apart(tmp_path: Path) -> None:
    a = generate(date(2026, 3, 16), tmp_path / "a", tmp_path / "truth_a", loan_book=LOAN_BOOK)
    b = generate(date(2026, 3, 16), tmp_path / "b", tmp_path / "truth_b", loan_book=LOAN_BOOK)
    assert a and [d.document_id for d in a] == [d.document_id for d in b]  # deterministic documents
    truth = json.loads(
        (tmp_path / "truth_a" / "2026-03-16" / f"{a[0].document_id}.json").read_text()
    )
    assert truth["document_id"] == a[0].document_id and "true" in truth and "stated" in truth
    assert not list((tmp_path / "a").rglob("*.json"))  # no ground truth next to the documents

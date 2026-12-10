"""Ground truth for each notice, computed BEFORE rendering (P10 deep dive §1).

Truth first means a PDF can never disagree with its label by accident; only the fault injector
creates disagreements, and it logs them. Every derived number uses tessera_core.credit.daycount,
the same functions the platform's validator uses.
"""

import csv
import hashlib
import random
from dataclasses import dataclass, field
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

from tessera_core.credit.daycount import all_in_rate, interest, period_days

LOANS = Path(__file__).resolve().parents[4] / "data" / "seeds" / "loans_TSR-PCRD.csv"
TYPES = ["rate_reset", "drawdown", "repayment", "fee", "pik"]
WEIGHTS = [40, 15, 20, 15, 10]
NOTICE_PROBABILITY = 0.20  # a sampling probability per loan and day, not money


@dataclass(frozen=True)
class Loan:
    loan_id: str
    principal: Decimal
    spread: Decimal  # fraction, e.g. 0.0450
    reference_rate: str
    floor: Decimal = Decimal("0.0100")
    commitment: Decimal | None = None


@dataclass
class Notice:
    notice_type: str
    loan_id: str
    business_date: date
    true: dict[str, Any]  # the correct values
    stated: dict[str, Any] = field(
        default_factory=dict
    )  # what the document says (faults change it)
    fault: dict[str, Any] | None = None

    def __post_init__(self) -> None:
        if not self.stated:
            self.stated = dict(self.true)


def load_loans(path: Path = LOANS) -> list[Loan]:
    with path.open() as fh:
        return [
            Loan(
                r["loan_id"],
                Decimal(r["principal"]),
                Decimal(r["spread_bp"]) / 10_000,
                r["reference_rate"],
                commitment=Decimal(r["principal"]) * Decimal("1.5"),
            )
            for r in csv.DictReader(fh)
        ]


def rng(seed: int, d: date, key: str) -> random.Random:
    digest = hashlib.sha256(f"{seed}|{d.isoformat()}|loan-notices|{key}".encode()).digest()
    return random.Random(int.from_bytes(digest[:8], "big"))  # noqa: S311 (simulation sampling)


def quarter_end(start: date) -> date:
    """Exclusive end of a quarterly interest period: three months on, minus one day
    (2026-03-16 -> 2026-06-15, 91 days: the Domain Doc's worked example A)."""
    m = start.month + 3
    y, m = start.year + (m - 1) // 12, (m - 1) % 12 + 1
    return date(y, m, min(start.day, 28)) - timedelta(days=1)


def rate_reset(loan: Loan, d: date, sofr: Decimal) -> dict[str, Any]:
    end = quarter_end(d)
    days = period_days(d, end)
    rate = all_in_rate(sofr, loan.spread, loan.floor)
    return {
        "loan_id": loan.loan_id,
        "fixing_date": d - timedelta(days=2),
        "period_start": d,
        "period_end": end,
        "ref_rate_name": loan.reference_rate,
        "ref_rate": sofr,
        "spread": loan.spread,
        "floor": loan.floor,
        "all_in_rate": rate,
        "day_count": "ACT/360",
        "days": days,
        "principal": loan.principal,
        "interest_amount": interest(loan.principal, rate, days),
    }


def build(notice_type: str, loan: Loan, d: date, sofr: Decimal, r: random.Random) -> dict[str, Any]:
    p = loan.principal
    if notice_type == "rate_reset":
        return rate_reset(loan, d, sofr)
    if notice_type == "drawdown":
        amount = Decimal(r.randrange(50, 300)) * 1000
        return {
            "loan_id": loan.loan_id,
            "effective_date": d,
            "amount": amount,
            "principal_before": p,
            "principal_after": p + amount,
            "commitment": loan.commitment,
        }
    if notice_type == "repayment":
        repaid = Decimal(r.randrange(10, 100)) * 1000
        paid = interest(p, all_in_rate(sofr, loan.spread, loan.floor), 91)
        return {
            "loan_id": loan.loan_id,
            "effective_date": d,
            "principal_repaid": repaid,
            "interest_paid": paid,
            "principal_before": p,
            "principal_after": p - repaid,
        }
    if notice_type == "fee":
        basis = loan.commitment - p if loan.commitment else p
        return {
            "loan_id": loan.loan_id,
            "effective_date": d,
            "fee_type": "COMMITMENT",
            "basis": basis,
            "fee_rate": Decimal("0.0050"),
            "days": 91,
            "amount": interest(basis, Decimal("0.0050"), 91),
        }
    pik = interest(p, Decimal("0.02"), 91)
    return {
        "loan_id": loan.loan_id,
        "effective_date": d,
        "pik_rate": Decimal("0.02"),
        "days": 91,
        "pik_amount": pik,
        "principal_before": p,
        "new_principal": p + pik,
    }


def notices_for(d: date, loans: list[Loan], sofr: Decimal, seed: int) -> list[Notice]:
    """The day's notices: each loan sends one with probability 20%, its type drawn by weight.
    Agent banks send notices on business days only (weekend effective dates would fail V8)."""
    if d.weekday() >= 5:
        return []
    out = []
    for loan in loans:
        r = rng(seed, d, loan.loan_id)
        if r.random() < NOTICE_PROBABILITY:
            kind = r.choices(TYPES, WEIGHTS)[0]
            out.append(Notice(kind, loan.loan_id, d, build(kind, loan, d, sofr, r)))
    return out

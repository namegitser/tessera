"""Deterministic validation of an extracted notice (P10 deep dive §5, step 10). The model reads;
code checks. Every rule is Decimal arithmetic rounded once to cents (ROUND_HALF_UP).

V0 is the defence against a *helpful* model: every extracted value must appear in the document
as its quote, and the quote must parse to that value. A model that "fixes" the agent bank's 55,200
to 54,600 has no quote for 54,600 and fails V0, so the notice goes to review.
"""

import re
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from tessera_core.credit.daycount import interest, period_days
from tessera_core.credit.schemas import (
    DrawdownNotice,
    FeeNotice,
    Notice,
    PikNotice,
    RateResetNotice,
    RepaymentNotice,
)

CENT = Decimal("0.01")
DATE_FORMATS = ("%d-%b-%Y", "%B %d, %Y", "%Y-%m-%d", "%d/%m/%Y", "%d %B %Y")


@dataclass(frozen=True)
class CheckResult:
    id: str
    passed: bool
    severity: str  # BLOCK or WARN
    detail: str = ""
    expected: str | None = None
    actual: str | None = None
    hint: str | None = None


@dataclass
class LoanContext:
    """What the platform knows about the loan, as of the notice's effective date."""

    loan_id: str
    currency: str
    principal: Decimal  # outstanding as of the effective date
    commitment: Decimal | None = None
    aliases: set[str] = field(default_factory=set)
    existing_events: set[tuple[str, date, Decimal]] = field(
        default_factory=set
    )  # (type, date, amount)
    sofr_fixings: dict[date, Decimal] = field(default_factory=dict)  # percent


def parse_money(text: str) -> Decimal | None:
    digits = re.sub(r"[^0-9.\-]", "", text.replace(",", ""))
    try:
        return Decimal(digits) if digits else None
    except InvalidOperation:
        return None


def parse_pct(text: str) -> Decimal | None:
    m = re.search(r"(-?\d+(?:\.\d+)?)\s*%", text)
    if m:
        return Decimal(m.group(1))
    m = re.search(r"(\d+)\s*bps", text)
    return Decimal(m.group(1)) / 100 if m else None


DATE_IN_TEXT = [  # (pattern, format): the agent bank's layouts, found inside a labelled quote
    (r"\d{4}-\d{2}-\d{2}", "%Y-%m-%d"),
    (r"\d{2}-[A-Z][a-z]{2}-\d{4}", "%d-%b-%Y"),
    (r"[A-Z][a-z]+ \d{2}, \d{4}", "%B %d, %Y"),
    (r"\d{2}/\d{2}/\d{4}", "%d/%m/%Y"),
    (r"\d{2} [A-Z][a-z]+ \d{4}", "%d %B %Y"),
]


def parse_date(text: str) -> date | None:
    """The one date in a quote such as 'Repayment Date 05-Jan-2026' (models quote the label too).
    Two different dates in one quote is ambiguous: None, so V0 fails and a person looks."""
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(text.strip(), fmt).date()  # noqa: DTZ007 (a date: no clock)
        except ValueError:
            continue
    found = set()
    for pattern, fmt in DATE_IN_TEXT:
        for m in re.finditer(pattern, text):
            try:
                found.add(datetime.strptime(m.group(), fmt).date())  # noqa: DTZ007
            except ValueError:
                continue
    return found.pop() if len(found) == 1 else None


def _norm(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip()


def evidence_match(n: Notice, document_text: str) -> CheckResult:
    """V0: each quoted value occurs in the text and parses to the extracted value."""
    text, quotes = _norm(document_text), {e.field: e.quote for e in n.evidence}
    problems = []
    for name, value in n.model_dump(
        exclude={"evidence", "doc_type", "currency", "loan_reference"}
    ).items():
        if value is None:
            continue
        quote = quotes.get(name)
        if quote is None or _norm(quote) not in text:
            problems.append(f"{name}: no verbatim quote in the document")
            continue
        parsed: Any
        if isinstance(value, date):
            parsed = parse_date(quote)
        elif name.endswith("_pct"):
            parsed = parse_pct(quote)
        elif isinstance(value, Decimal):
            parsed = parse_money(quote)
        else:
            parsed = quote if isinstance(value, str) else value
        if isinstance(value, str) and value in quote:
            continue  # text value inside a labelled quote ("Fee Type: COMMITMENT")
        if parsed != value and not (isinstance(value, int) and str(value) in quote):
            problems.append(f"{name}: quote {quote!r} parses to {parsed}, extracted {value}")
    return CheckResult("V0", not problems, "BLOCK", "; ".join(problems) or "all values quoted")


def _diagnose(n: RateResetNotice, rate: Decimal, days: int) -> str | None:
    for label, d, basis in (
        ("92 days" if days == 91 else f"{days + 1} days", days + 1, "ACT/360"),
        (f"{days - 1} days", days - 1, "ACT/360"),
        ("an ACT/365 basis", days, "ACT/365"),
    ):
        if interest(n.principal, rate, d, basis) == n.interest_amount:
            return f"stated amount matches {label}"
    if (
        interest(n.principal, max(n.reference_rate_pct, n.floor_pct or Decimal(0)) / 100, days)
        == n.interest_amount
    ):
        return "stated amount matches the rate without the spread"
    return None


def check_rate_reset(n: RateResetNotice) -> list[CheckResult]:
    days = period_days(n.period_start, n.period_end)
    ref = max(n.reference_rate_pct, n.floor_pct or Decimal(0))
    all_in = ref + n.spread_pct
    rate = all_in / 100
    computed = interest(n.principal, rate, days)
    out = [
        CheckResult(
            "V6",
            n.all_in_rate_pct == all_in,
            "BLOCK",
            "all-in = max(ref, floor) + spread",
            str(all_in),
            str(n.all_in_rate_pct),
        ),
        CheckResult(
            "V7",
            n.stated_days in (None, days),
            "BLOCK",
            "days = period end - start (end exclusive)",
            str(days),
            str(n.stated_days),
        ),
    ]
    diff = abs(n.interest_amount - computed)
    out.append(
        CheckResult(
            "V5",
            diff <= CENT,
            "BLOCK",
            f"|stated - computed| = {diff}",
            str(computed),
            str(n.interest_amount),
            None if diff <= CENT else _diagnose(n, rate, days),
        )
    )
    return out


def check_principal(n: Notice, ctx: LoanContext) -> list[CheckResult]:
    out = []
    if isinstance(n, DrawdownNotice):
        after = n.principal_before + n.amount
        out.append(
            CheckResult(
                "V4",
                n.principal_after == after,
                "BLOCK",
                "after = before + drawdown",
                str(after),
                str(n.principal_after),
            )
        )
        if ctx.commitment is not None:
            out.append(
                CheckResult(
                    "V3",
                    after <= ctx.commitment,
                    "BLOCK",
                    "within the facility limit",
                    str(ctx.commitment),
                    str(after),
                )
            )
    elif isinstance(n, RepaymentNotice):
        before = n.principal_before if n.principal_before is not None else ctx.principal
        after = before - n.principal_repaid
        out.append(
            CheckResult(
                "V4",
                n.principal_after == after,
                "BLOCK",
                "after = before - repayment",
                str(after),
                str(n.principal_after),
            )
        )
    elif isinstance(n, PikNotice):
        days = 91  # quarterly PIK period
        pik = interest(n.principal_before, n.pik_rate_pct / 100, days)
        ok = (
            abs(n.pik_amount - pik) <= CENT and n.new_principal == n.principal_before + n.pik_amount
        )
        out.append(
            CheckResult(
                "V10", ok, "BLOCK", "PIK amount and new principal", str(pik), str(n.pik_amount)
            )
        )
    if hasattr(n, "principal_before") and getattr(n, "principal_before", None) is not None:
        before = n.principal_before
        out.append(
            CheckResult(
                "V4",
                before == ctx.principal,
                "BLOCK",
                "principal before = the platform's",
                str(ctx.principal),
                str(before),
            )
        )
    return out


def refers_to(reference: str, ctx: LoanContext) -> bool:
    """Exact id or alias, or one appearing as a whole word inside the reference as written
    ("Facility LN-PCRD-015"). Whole words, so LN-PCRD-01 never matches inside LN-PCRD-015."""
    names = {ctx.loan_id} | ctx.aliases
    return reference in names or any(
        re.search(rf"(?<![\w-]){re.escape(name)}(?![\w-])", reference) for name in names
    )


def resolve_loan(reference: str, loans: Iterable[LoanContext]) -> LoanContext | None:
    """The single loan the reference names; none or several -> None (V1 fails, a person decides)."""
    hits = [c for c in loans if refers_to(reference, c)]
    return hits[0] if len(hits) == 1 else None


def validate(n: Notice, document_text: str, ctx: LoanContext | None) -> list[CheckResult]:
    checks = [evidence_match(n, document_text)]
    known = ctx is not None and refers_to(n.loan_reference, ctx)
    checks.append(
        CheckResult("V1", known, "BLOCK", f"loan {n.loan_reference!r} resolves to one active loan")
    )
    if not known or ctx is None:
        return checks
    checks.append(
        CheckResult("V2", n.currency == ctx.currency, "BLOCK", "currency", ctx.currency, n.currency)
    )
    checks.append(
        CheckResult(
            "V8", n.effective_date.weekday() < 5, "BLOCK", "effective date is a business day"
        )
    )
    if isinstance(n, RateResetNotice):
        checks += check_rate_reset(n)
        fixing = ctx.sofr_fixings.get(n.effective_date)
        if fixing is not None:
            checks.append(
                CheckResult(
                    "V11",
                    fixing == n.reference_rate_pct,
                    "WARN",
                    "fixing matches market data",
                    str(fixing),
                    str(n.reference_rate_pct),
                )
            )
    checks += check_principal(n, ctx)
    if isinstance(n, FeeNotice):  # V12 (design addition): fee arithmetic, like V5 for interest
        fee = interest(n.basis, n.fee_rate_pct / 100, n.days)
        checks.append(
            CheckResult(
                "V12",
                abs(n.amount - fee) <= CENT,
                "BLOCK",
                "fee = basis x rate x days / 360",
                str(fee),
                str(n.amount),
            )
        )
    amount = getattr(n, "amount", getattr(n, "interest_amount", None))
    if amount is not None:
        dup = (n.doc_type, n.effective_date, amount) in ctx.existing_events
        checks.append(CheckResult("V9", not dup, "BLOCK", "not a duplicate of a current event"))
    return checks


def confidence(
    checks: list[CheckResult], doc_type_matches: bool, ocr_pages: list[int], hidden_text: str
) -> str:
    """Rule-based, never the model's self-report: HIGH only if nothing at all is doubtful."""
    clean = all(c.passed for c in checks)  # includes WARNs: a warning is doubt
    return "HIGH" if clean and doc_type_matches and not ocr_pages and not hidden_text else "LOW"

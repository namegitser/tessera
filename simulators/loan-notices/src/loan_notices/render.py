"""Rendering: Jinja2 lays out the content, reportlab draws the PDF (P10 deep dive §1).

Five layouts, each with its own conventions for dates, money and rates, so an extractor cannot
rely on one format. reportlab runs in invariant mode: the same notice gives the same bytes, hence
the same SHA-256 document id, run after run (the golden day must be reproducible).
"""

import hashlib
import io
from datetime import UTC, date, datetime
from decimal import Decimal
from email.message import EmailMessage
from email.utils import format_datetime
from pathlib import Path
from typing import Any

from jinja2 import Environment, FileSystemLoader, StrictUndefined
from reportlab import rl_config

rl_config.invariant = 1  # no timestamps or random ids in the PDF: deterministic bytes

TITLES = {
    "rate_reset": "Interest Rate Reset",
    "drawdown": "Drawdown",
    "repayment": "Repayment",
    "fee": "Fee Payment",
    "pik": "PIK Capitalisation",
}
FIELDS = {
    "rate_reset": [
        ("period_start", "Interest Period Start"),
        ("period_end", "Interest Period End"),
        ("ref_rate", "Reference Rate (Term SOFR)"),
        ("spread", "Applicable Margin"),
        ("all_in_rate", "All-in Rate"),
        ("principal", "Outstanding Principal"),
        ("interest_amount", "Interest Amount Due"),
    ],
    "drawdown": [
        ("effective_date", "Drawdown Date"),
        ("amount", "Drawdown Amount"),
        ("principal_before", "Principal Before"),
        ("principal_after", "Principal After"),
        ("commitment", "Total Commitment"),
    ],
    "repayment": [
        ("effective_date", "Repayment Date"),
        ("principal_repaid", "Principal Repaid"),
        ("interest_paid", "Interest Paid"),
        ("principal_after", "Outstanding After Repayment"),
    ],
    "fee": [
        ("effective_date", "Payment Date"),
        ("fee_type", "Fee Type"),
        ("basis", "Fee Basis"),
        ("fee_rate", "Fee Rate"),
        ("days", "Accrual Days"),
        ("amount", "Fee Amount"),
    ],
    "pik": [
        ("effective_date", "Capitalisation Date"),
        ("pik_rate", "PIK Rate"),
        ("pik_amount", "PIK Amount"),
        ("principal_before", "Principal Before"),
        ("new_principal", "New Principal"),
    ],
}
ALT = {
    "interest_amount": "Amount payable",
    "principal_after": "New outstanding balance",
    "new_principal": "Principal after capitalisation",
}
RATES = {"ref_rate", "spread", "all_in_rate", "fee_rate", "pik_rate", "floor"}
ENV = Environment(
    loader=FileSystemLoader(Path(__file__).with_name("templates")),
    undefined=StrictUndefined,
    autoescape=False,  # noqa: S701 (renders PDF text, never HTML: nothing to escape)
    keep_trailing_newline=True,
)  # noqa: S701 (PDF text, not HTML)


def fmt_date(d: date, style: int) -> str:
    return {
        1: d.strftime("%d-%b-%Y"),
        2: d.strftime("%B %d, %Y"),
        3: d.isoformat(),
        4: d.strftime("%d/%m/%Y"),
        5: d.strftime("%d %B %Y"),
    }[style]


def fmt_money(v: Decimal, style: int) -> str:
    return {
        1: f"USD {v:,.2f}",
        2: f"${v:,.2f}",
        3: f"{v:.2f} USD",
        4: f"USD {v:,.2f}",
        5: f"US${v:,.2f}",
    }[style]


def fmt_rate(key: str, v: Decimal, style: int, stated: dict[str, Any]) -> str:
    pct = f"{v * 100:.2f}%"
    if key == "all_in_rate" and style in (2, 5):
        return f"Term SOFR + {stated['spread'] * 10_000:.0f} bps ({pct})"
    return pct


def format_value(key: str, stated: dict[str, Any], style: int) -> str:
    """How layout `style` prints one value (evals quote exactly what a reader sees)."""
    v = stated[key]
    if isinstance(v, date):
        return fmt_date(v, style)
    if key in RATES:
        return fmt_rate(key, v, style, stated)
    if isinstance(v, Decimal):
        return fmt_money(v, style)
    return str(v)


def markup(notice_type: str, stated: dict[str, Any], template: int) -> str:
    def value(key: str, style: int) -> str:
        return format_value(key, stated, style)

    return ENV.get_template(f"t{template}.j2").render(
        title=TITLES[notice_type],
        s=stated,
        fields=FIELDS[notice_type],
        value=value,
        date=fmt_date,
        alt=lambda key, label: ALT.get(key, label),
    )


def pdf(text: str) -> bytes:
    from reportlab.lib import colors
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.styles import getSampleStyleSheet
    from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

    styles, story, rows = getSampleStyleSheet(), [], []

    def flush() -> None:
        if rows:
            t = Table(list(rows), hAlign="LEFT")
            t.setStyle(TableStyle([("GRID", (0, 0), (-1, -1), 0.4, colors.grey)]))
            story.append(t)
            story.append(Spacer(1, 8))
            rows.clear()

    for line in text.splitlines():
        if line.startswith("| "):
            rows.append([c.strip() for c in line[2:].split("|")])
            continue
        flush()
        if line.startswith("# "):
            story.append(Paragraph(line[2:], styles["Title"]))
        elif line.startswith("> "):
            story.append(Paragraph(line[2:], styles["Normal"]))
            story.append(Spacer(1, 6))
    flush()
    buf = io.BytesIO()
    SimpleDocTemplate(buf, pagesize=A4, title="Notice", author="AGENT-ONE").build(story)
    return buf.getvalue()


def eml(text: str, subject: str, sent: date) -> bytes:
    """An email notice (about 10% of them): the same content as plain text."""
    msg = EmailMessage()
    msg["From"], msg["To"], msg["Subject"] = (
        "agency@agent-one.example",
        "ops@tessera.example",
        subject,
    )
    msg["Date"] = format_datetime(datetime(sent.year, sent.month, sent.day, 9, 0, tzinfo=UTC))
    # deterministic (make_msgid adds randomness): same notice, same bytes, same document id
    msg["Message-ID"] = (
        f"<{hashlib.sha256((subject + sent.isoformat()).encode()).hexdigest()[:24]}"
        "@agent-one.example>"
    )
    body = "\n".join(
        line.lstrip("#>| ").replace(" | ", ": ") for line in text.splitlines() if line.strip()
    )
    msg.set_content(body)
    return bytes(msg)

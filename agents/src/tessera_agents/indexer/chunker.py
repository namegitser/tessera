"""Chunk a parsed document for retrieval (P11 deep dive §5; Tech Doc 10.5).

Line-based windows of about TARGET tokens with OVERLAP tokens carried into the next chunk; a
line is never split (a table row stays whole). Each chunk is prefixed with a header such as
[Loan LN-PCRD-021 · AGENT-ONE · RATE_RESET · 2026-03-16 · p.1]: BM25 then finds the loan id in
every chunk, and the embedding gets context for an otherwise bare table.
Metadata comes from the text deterministically (no LLM): the facility id by pattern, the notice
type from its title, the first date in any of the agent's five layouts.
chunk_id = sha256(document_id | chunk_index | CHUNKER_VERSION): re-indexing is idempotent, and a
chunker change yields new ids (a full rebuild), never a silent mix.
"""

import hashlib
import re
from dataclasses import dataclass
from datetime import date, datetime

from tessera_core.search import LOAN_ID

CHUNKER_VERSION = "lines-500-75-v1"
TARGET, OVERLAP = 500, 75
TITLES = {  # notice title (lower case) -> doc_type, longest first so "fee payment" wins over "fee"
    "interest rate reset": "RATE_RESET",
    "pik capitalisation": "PIK",
    "fee payment": "FEE",
    "repayment": "REPAYMENT",
    "drawdown": "DRAWDOWN",
}
DATES = [  # (pattern, strptime format): the agent's five layouts
    (r"\b\d{2}-[A-Z][a-z]{2}-\d{4}\b", "%d-%b-%Y"),
    (r"\b[A-Z][a-z]+ \d{2}, \d{4}\b", "%B %d, %Y"),
    (r"\b\d{4}-\d{2}-\d{2}\b", "%Y-%m-%d"),
    (r"\b\d{2}/\d{2}/\d{4}\b", "%d/%m/%Y"),
    (r"\b\d{2} [A-Z][a-z]+ \d{4}\b", "%d %B %Y"),
]


@dataclass(frozen=True)
class Chunk:
    chunk_id: str
    document_id: str
    chunk_index: int
    doc_family: str
    fund_id: str
    book_id: str | None
    loan_id: str | None
    counterparty_id: str | None
    doc_type: str | None
    doc_date: date | None
    page_from: int
    page_to: int
    header: str
    text: str
    token_count: int
    chunker_version: str


def first_date(text: str) -> date | None:
    found = []
    for pattern, fmt in DATES:
        for m in re.finditer(pattern, text):
            try:
                found.append((m.start(), datetime.strptime(m.group(), fmt).date()))  # noqa: DTZ007 (a date)
            except ValueError:
                continue
    return min(found)[1] if found else None


def metadata(text: str) -> tuple[str | None, str | None, date | None]:
    """(loan_id, doc_type, doc_date)."""
    low = " ".join(text.lower().split())  # titles wrap across PDF lines
    loan = LOAN_ID.search(text)
    doc_type = next((t for title, t in TITLES.items() if title in low), None)
    return (loan.group() if loan else None), doc_type, first_date(text)


def chunk(document_id: str, text: str, pages: int = 1) -> list[Chunk]:
    """Loan notices: fund TSR-MASTER, book TSR-PCRD, sent by the agent bank AGENT-ONE."""
    loan_id, doc_type, doc_date = metadata(text)
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    windows: list[list[str]] = []
    current: list[str] = []
    for line in lines:
        if current and sum(len(x.split()) for x in current) + len(line.split()) > TARGET:
            windows.append(list(current))  # a copy: building the overlap pops from current
            tail: list[str] = []
            while current and sum(len(x.split()) for x in tail) < OVERLAP:
                tail.insert(0, current.pop())
            current = tail
        current.append(line)
    if current:
        windows.append(current)
    out = []
    for i, window in enumerate(windows):
        header = (
            f"[Loan {loan_id or '?'} · AGENT-ONE · {doc_type or 'NOTICE'} · "
            f"{doc_date or '?'} · p.1{f'-{pages}' if pages > 1 else ''}]"
        )
        body = "\n".join(window)
        out.append(
            Chunk(
                chunk_id=hashlib.sha256(
                    f"{document_id}|{i}|{CHUNKER_VERSION}".encode()
                ).hexdigest(),
                document_id=document_id,
                chunk_index=i,
                doc_family="loan_notice",
                fund_id="TSR-MASTER",
                book_id="TSR-PCRD",
                loan_id=loan_id,
                counterparty_id="AGENT-ONE",
                doc_type=doc_type,
                doc_date=doc_date,
                page_from=1,
                page_to=pages,
                header=header,
                text=body,
                token_count=len(body.split()),
                chunker_version=CHUNKER_VERSION,
            )
        )
    return out

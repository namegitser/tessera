"""Posting a validated notice (P10 step 11; deep dive §5 step 5).

A deterministic function writes the event to credit_staging.loan_event_postings; the Spark job
post_loan_events MERGEs pending postings into bitemporal silver. The unique key
(source_document_id, event_seq) makes a re-run or a resumed graph unable to double-post. The
extraction worker's database role can insert here and nowhere else: the LLM never holds write
credentials, and the decision to post was made by code (ADR 0012) or by a human.
"""

import json
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from tessera_core.credit.schemas import Notice

DDL = """
CREATE SCHEMA IF NOT EXISTS credit_staging;
CREATE TABLE IF NOT EXISTS credit_staging.loan_event_postings (
    source_document_id text NOT NULL,
    event_seq          int  NOT NULL,
    loan_id            text NOT NULL,
    event_type         text NOT NULL,
    effective_date     date NOT NULL,
    amount             numeric(38, 10),
    payload            jsonb NOT NULL,          -- the validated notice, decimals as strings
    posting_basis      text NOT NULL
        CHECK (posting_basis IN ('VALIDATED_AUTO', 'HUMAN_APPROVED', 'HUMAN_CORRECTED')),
    approved_by        text,
    rule_version       text NOT NULL,
    posted_at          timestamptz NOT NULL DEFAULT now(),
    merged_at          timestamptz,             -- set by post_loan_events once in silver
    PRIMARY KEY (source_document_id, event_seq)
);
"""
EVENT_TYPE = {
    "RATE_RESET": "RATE_RESET",
    "DRAWDOWN": "DRAWDOWN",
    "REPAYMENT": "REPAYMENT",
    "FEE": "FEE",
    "PIK": "PIK_CAPITALISATION",
}
RULE_VERSION = "adr-0012-v1"  # the auto-post policy every VALIDATED_AUTO posting cites


@dataclass(frozen=True)
class Posted:
    inserted: bool  # False: already posted (a re-run or a resumed thread)


def amount_of(n: Notice) -> Decimal | None:
    for name in ("amount", "interest_amount", "principal_repaid", "pik_amount"):
        value = getattr(n, name, None)
        if isinstance(value, Decimal):
            return value
    return None


def post_event(
    conn: Any,
    n: Notice,
    loan_id: str,
    document_id: str,
    basis: str,
    approved_by: str | None = None,
    event_seq: int = 1,
) -> Posted:
    cur = conn.execute(
        """INSERT INTO credit_staging.loan_event_postings
               (source_document_id, event_seq, loan_id, event_type, effective_date, amount, payload,
                posting_basis, approved_by, rule_version)
           VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s)
           ON CONFLICT (source_document_id, event_seq) DO NOTHING""",
        (
            document_id,
            event_seq,
            loan_id,
            EVENT_TYPE[n.doc_type],
            n.effective_date,
            amount_of(n),
            json.dumps(n.model_dump(mode="json")),
            basis,
            approved_by,
            RULE_VERSION,
        ),
    )
    return Posted(cur.rowcount == 1)

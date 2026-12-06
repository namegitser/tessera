"""Idempotent intake (P10 step 6): the same bytes twice -> one row; metadata from the bytes."""

import os
from datetime import date
from decimal import Decimal

import pytest

from loan_notices import render
from loan_notices.ground_truth import Loan, Notice, rate_reset
from tessera_agents.intake import DDL, describe, ingest

L1 = Loan("L1", Decimal("500000.00"), Decimal("0.0600"), "SOFR")
NOTICE = Notice(
    "rate_reset", "L1", date(2026, 3, 16), rate_reset(L1, date(2026, 3, 16), Decimal("0.0530"))
)


def test_metadata_comes_from_the_bytes() -> None:
    text = render.markup(NOTICE.notice_type, NOTICE.stated, 1)
    pdf, eml = render.pdf(text), render.eml(text, "Interest Rate Reset L1", date(2026, 3, 16))
    assert describe(pdf, "a.pdf")["channel"] == "OBJECT_DROP"
    m = describe(eml, "a.eml")
    assert (m["channel"], m["content_type"], m["subject"]) == (
        "MAILBOX",
        "message/rfc822",
        "Interest Rate Reset L1",
    )
    assert (
        describe(pdf, "a.pdf")["document_id"] == describe(pdf, "renamed.pdf")["document_id"]
    )  # content, not name


@pytest.mark.skipif("TESSERA_OPS_DSN" not in os.environ, reason="needs the ops database")
def test_the_same_document_twice_is_one_row() -> None:
    import psycopg

    pdf = render.pdf(render.markup(NOTICE.notice_type, NOTICE.stated, 3))
    with psycopg.connect(os.environ["TESSERA_OPS_DSN"], autocommit=True) as conn:
        conn.execute(DDL)
        first = ingest(conn, pdf, "notice.pdf")
        again = ingest(conn, pdf, "notice-resent.pdf")  # a redelivery
        assert again.document_id == first.document_id and again.inserted is False
        row = conn.execute(
            "SELECT count(*) FROM docs.documents WHERE document_id = %s", (first.document_id,)
        ).fetchone()
        assert row is not None
        (n,) = row
        assert n == 1
        conn.execute("DELETE FROM docs.documents WHERE document_id = %s", (first.document_id,))

"""Posting and resume (P10 steps 11–12): the unique key makes re-posting a no-op, the graph posts
once, and a paused thread resumes from its Postgres checkpoint in a NEW process (a restarted
worker) without redoing the work."""

import os
from decimal import Decimal
from typing import Any

import pytest
from test_extraction import LOANS, MockModel, notice_pdf

from loan_notices.ground_truth import Loan
from tessera_agents.graphs.extraction import build
from tessera_core.credit.posting import DDL, post_event
from tessera_core.credit.schemas import RateResetNotice

D = Decimal
NEEDS_DB = pytest.mark.skipif("TESSERA_OPS_DSN" not in os.environ, reason="needs the ops database")


def notice_a() -> RateResetNotice:
    model = MockModel("L1", "500000.00", "6.00", "11.30", "14281.94")
    return RateResetNotice.model_validate(model.extract("RATE_RESET", ""))


def test_the_graph_posts_exactly_once() -> None:
    calls: list[tuple[str, str]] = []
    graph = build(
        MockModel("L1", "500000.00", "6.00", "11.30", "14281.94"),
        LOANS,
        poster=lambda n, loan_id, basis: calls.append((loan_id, basis)),
    )
    state = graph.invoke(
        {"data": notice_pdf(Loan("L1", D("500000.00"), D("0.0600"), "SOFR"))},
        {"configurable": {"thread_id": "post:A"}},
    )
    assert state["status"] == "AUTO_POST" and calls == [("L1", "VALIDATED_AUTO")]


@NEEDS_DB
def test_posting_twice_is_one_row() -> None:
    import psycopg

    with psycopg.connect(os.environ["TESSERA_OPS_DSN"], autocommit=True) as conn:
        conn.execute(DDL)
        doc = "test-doc-" + "a" * 40
        assert post_event(conn, notice_a(), "L1", doc, "VALIDATED_AUTO").inserted
        assert not post_event(
            conn, notice_a(), "L1", doc, "VALIDATED_AUTO"
        ).inserted  # replay: no-op
        row = conn.execute(
            "SELECT count(*), max(amount) FROM credit_staging.loan_event_postings"
            " WHERE source_document_id = %s",
            (doc,),
        ).fetchone()
        assert row is not None and row[0] == 1 and row[1] == D("14281.94")
        conn.execute(
            "DELETE FROM credit_staging.loan_event_postings WHERE source_document_id = %s", (doc,)
        )


@NEEDS_DB
def test_a_paused_thread_resumes_in_a_new_process() -> None:
    from langgraph.checkpoint.postgres import PostgresSaver
    from langgraph.types import Command

    thread = {"configurable": {"thread_id": "extract:resume-test-" + os.urandom(4).hex()}}
    pdf = notice_pdf(Loan("L2", D("2000000.00"), D("0.0550"), "SOFR"), D("55200.00"))
    model = MockModel("L2", "2000000.00", "5.50", "10.80", "55200.00")
    with PostgresSaver.from_conn_string(os.environ["TESSERA_OPS_DSN"]) as saver:
        saver.setup()
        paused: Any = build(model, LOANS, checkpointer=saver).invoke({"data": pdf}, thread)
        assert "__interrupt__" in paused
    with PostgresSaver.from_conn_string(
        os.environ["TESSERA_OPS_DSN"]
    ) as saver:  # the "restarted worker"
        resumed = build(model, LOANS, checkpointer=saver).invoke(
            Command(resume={"action": "CORRECT", "corrections": {"interest_amount": "54600.00"}}),
            thread,
        )
        assert (
            resumed["status"] == "HUMAN_CORRECTED" and resumed["checks"]
        )  # state came from Postgres

"""P10 §2 and steps 5, 6, 10-12: intake -> event -> worker -> durable state, at-least-once safe.

Without a database: the event contract round-trips, keys are content addresses, an unacked event
comes back. With TESSERA_OPS_DSN: drop once = one event; notice A posts once even when its event
is delivered twice; notice B waits in review; a crashed run resumes from its checkpoint; a poison
document is dead-lettered after three tries; a provider outage never is.
"""

import os
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pytest
from test_extraction import LOANS, MockModel, notice_pdf

from loan_notices.ground_truth import Loan
from tessera_agents.documents.queue import MemoryQueue, decode, encode
from tessera_agents.documents.store import MemoryDocumentStore, key_for
from tessera_agents.extraction_worker import handle, is_transient
from tessera_agents.graphs.extraction import build

D = Decimal


def test_event_round_trips_through_the_avro_contract() -> None:
    record = {
        "document_id": "ab" * 32,
        "bucket": "tessera-documents",
        "key": "incoming/x.pdf",
        "size_bytes": 1234,
        "content_type": "application/pdf",
        "channel": "OBJECT_DROP",
        "file_name": "x.pdf",
        "event_time": datetime(2026, 3, 16, 9, 30, tzinfo=UTC),
        "attempts": 0,
        "error": None,
    }
    payload = encode(record, schema_id=7)
    assert payload[0] == 0 and int.from_bytes(payload[1:5], "big") == 7  # Confluent wire format
    assert decode(payload) == record


def test_keys_are_content_addresses_and_unacked_events_come_back() -> None:
    doc, key = key_for(b"%PDF-1.4 x", "n.pdf")
    assert key == f"incoming/{doc}.pdf" and key_for(b"From: a", "m.eml")[1].endswith(".eml")
    q = MemoryQueue()
    q.publish({"document_id": "1"})
    assert q.receive(0) == q.receive(0) == {"document_id": "1"}  # not acked: delivered again
    q.ack()
    assert q.receive(0) is None


def test_provider_errors_are_transient_document_errors_are_not() -> None:
    class APIConnectionError(Exception):
        __module__ = "litellm.exceptions"

    assert is_transient(APIConnectionError()) and not is_transient(ValueError("bad pdf"))


@pytest.fixture(scope="module")
def db() -> Iterator[str]:
    url = os.environ.get("TESSERA_OPS_DSN")
    if not url:
        pytest.skip("needs the ops database: TESSERA_OPS_DSN")
    import psycopg

    from ops_api.db import migrate
    from tessera_agents.intake import DDL
    from tessera_core.credit.posting import DDL as POSTING_DDL

    migrate(url)
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute(DDL)
        conn.execute(POSTING_DDL)
    yield url


def unique(pdf: bytes) -> bytes:
    return pdf + f"\n% test {uuid.uuid4()}\n".encode()  # bytes after %%EOF: same document


class Flaky(MockModel):
    """Fails the first `fails` extractions with `error`, then behaves."""

    def __init__(self, fails: int, error: Exception, *a: str) -> None:
        super().__init__(*a)
        self.fails, self.error, self.classified = fails, error, 0

    def classify(self, text: str) -> str:
        self.classified += 1
        return super().classify(text)

    def extract(self, doc_type: str, text: str) -> dict[str, Any]:
        if self.fails > 0:
            self.fails -= 1
            raise self.error
        return super().extract(doc_type, text)


A = ("L1", "500000.00", "6.00", "11.30", "14281.94")
B = ("L2", "2000000.00", "5.50", "10.80", "55200.00")


def setup_doc(conn: Any, pdf: bytes) -> tuple[MemoryDocumentStore, MemoryQueue, dict[str, Any]]:
    from tessera_agents.intake import drop

    store, queue = MemoryDocumentStore(), MemoryQueue()
    assert drop(conn, store, queue, pdf, "n.pdf").inserted
    assert not drop(conn, store, queue, pdf, "n.pdf").inserted  # dropped twice, announced once
    assert len(queue.events) == 1
    return store, queue, queue.receive(0) or {}


def graph_for(conn: Any, model: Any) -> Any:
    from langgraph.checkpoint.memory import InMemorySaver

    from tessera_core.credit.posting import post_event

    def poster(n: Any, loan_id: str, basis: str) -> None:
        post_event(conn, n, loan_id, current["doc"], basis)

    current: dict[str, str] = {}
    graph = build(model, LOANS, checkpointer=InMemorySaver(), poster=poster)
    graph.current = current  # the worker sets the document being handled
    return graph


def postings(conn: Any, doc: str) -> int:
    return int(
        conn.execute(
            "SELECT count(*) FROM credit_staging.loan_event_postings WHERE source_document_id = %s",
            (doc,),
        ).fetchone()[0]
    )


def test_notice_a_posts_once_even_when_delivered_twice(db: str) -> None:
    import psycopg

    with psycopg.connect(db, autocommit=True) as conn:
        pdf = unique(notice_pdf(Loan("L1", D("500000.00"), D("0.0600"), "SOFR")))
        store, queue, event = setup_doc(conn, pdf)
        graph = graph_for(conn, MockModel(*A))
        graph.current["doc"] = event["document_id"]
        assert handle(conn, store, queue, graph, event) == "POSTED"
        assert handle(conn, store, queue, graph, event) == "POSTED"  # redelivery: acked, skipped
        assert postings(conn, event["document_id"]) == 1


def test_notice_b_waits_in_review(db: str) -> None:
    import psycopg

    with psycopg.connect(db, autocommit=True) as conn:
        pdf = unique(notice_pdf(Loan("L2", D("2000000.00"), D("0.0550"), "SOFR"), D("55200.00")))
        store, queue, event = setup_doc(conn, pdf)
        graph = graph_for(conn, MockModel(*B))
        assert handle(conn, store, queue, graph, event) == "IN_REVIEW"
        row = conn.execute(
            "SELECT thread_id, doc_type FROM docs.review_queue WHERE document_id = %s",
            (event["document_id"],),
        ).fetchone()
        assert row == (f"extract:{event['document_id']}", "RATE_RESET")
        assert postings(conn, event["document_id"]) == 0


def test_crashed_run_resumes_from_its_checkpoint(db: str) -> None:
    import psycopg

    with psycopg.connect(db, autocommit=True) as conn:
        pdf = unique(notice_pdf(Loan("L1", D("500000.00"), D("0.0600"), "SOFR")))
        store, queue, event = setup_doc(conn, pdf)
        model = Flaky(1, RuntimeError("worker killed"), *A)
        graph = graph_for(conn, model)
        graph.current["doc"] = event["document_id"]
        with pytest.raises(RuntimeError):
            handle(conn, store, queue, graph, event)  # not acked
        assert handle(conn, store, queue, graph, event) == "POSTED"
        assert model.classified == 1  # resumed at extract: parse and classify did not run again
        assert postings(conn, event["document_id"]) == 1


def test_poison_document_dead_letters_but_an_outage_never_does(db: str) -> None:
    import psycopg

    class RateLimitError(Exception):
        __module__ = "litellm.exceptions"

    with psycopg.connect(db, autocommit=True) as conn:
        pdf = unique(notice_pdf(Loan("L1", D("500000.00"), D("0.0600"), "SOFR")))
        store, queue, event = setup_doc(conn, pdf)
        outage = graph_for(conn, Flaky(5, RateLimitError("429"), *A))
        for _ in range(4):
            with pytest.raises(RateLimitError):
                handle(conn, store, queue, outage, event)
        status = conn.execute(
            "SELECT status, attempts FROM docs.documents WHERE document_id = %s",
            (event["document_id"],),
        ).fetchone()
        assert status == ("RETRY_LATER", 0) and queue.dead == []
        poison = graph_for(conn, Flaky(9, ValueError("unreadable"), *A))
        for _ in range(2):
            with pytest.raises(ValueError):
                handle(conn, store, queue, poison, event)
        assert handle(conn, store, queue, poison, event) == "FAILED_TO_PARSE"
        assert queue.dead[0]["attempts"] == 3 and "unreadable" in queue.dead[0]["error"]

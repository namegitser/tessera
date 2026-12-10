"""The extraction worker (P10 deep dive §2 and §5, steps 10-12): events in, durable states out.

    PYTHONPATH=pipelines python -m tessera_agents.extraction_worker [--once]

For each documents.object_created.v1 event: re-read the object and check its SHA-256, run the
extraction graph on thread extract:<document_id> (Postgres checkpointer), then either code posts
it (ADR 0012) or the run pauses in docs.review_queue for a human. The event is acked only after
that durable state. Delivery is at-least-once, so:

- a document already in a terminal state is acked and skipped (content hash = idempotency key);
- a run that crashed mid-graph resumes from its last checkpoint (same thread), never restarts;
- postings carry a unique (source_document_id, event_seq), so a replay cannot double-post;
- three failures dead-letter the document (documents.object_created.dlq.v1, FAILED_TO_PARSE).

At startup the unskippable eval gate (P13 §10) refuses to run without a passing extraction eval
for the current models, prompt and code.
"""

import argparse
import csv
import hashlib
import json
import sys
import time
from decimal import Decimal
from pathlib import Path
from typing import Any

from tessera_core.credit.validation import LoanContext

LOAN_BOOK = Path(__file__).resolve().parents[3] / "data" / "seeds" / "loans_TSR-PCRD.csv"
TERMINAL = {"POSTED", "IN_REVIEW", "REJECTED", "OTHER", "FAILED_TO_PARSE"}
MAX_ATTEMPTS = 3
BACKOFF_S = 10
OUTCOME = {"AUTO_POST": "POSTED", "HUMAN_APPROVED": "POSTED", "HUMAN_CORRECTED": "POSTED"}


def load_loans(path: Path = LOAN_BOOK) -> dict[str, LoanContext]:
    """The loan book the validator checks against (the console reads the same file)."""
    with path.open() as fh:
        return {
            r["loan_id"]: LoanContext(r["loan_id"], r["currency"], Decimal(r["principal"]))
            for r in csv.DictReader(fh)
        }


def handle(
    conn: Any, store: Any, queue: Any, graph: Any, record: dict[str, Any], recorder: Any = None
) -> str:
    """One event to one durable state; returns the document's status. Raises = do not ack."""
    from tessera_agents.graphs.extraction import PROMPT
    from tessera_agents.intake import ingest
    from tessera_agents.tracing import agent_run

    doc = record["document_id"]
    row = conn.execute(
        "SELECT status, attempts FROM docs.documents WHERE document_id = %s", (doc,)
    ).fetchone()
    if row is not None and row[0] in TERMINAL:
        return str(row[0])  # a redelivery: the work is done
    data = store.get(record["key"])
    if hashlib.sha256(data).hexdigest() != doc:  # never trust the event over the bytes
        return dead_letter(conn, queue, record, "content hash does not match the document id")
    if row is None:
        ingest(conn, data, record["file_name"], f"s3://{record['bucket']}/{record['key']}")
    thread = {"configurable": {"thread_id": f"extract:{doc}"}}
    try:
        with agent_run("extraction", doc, None, PROMPT.name, recorder):
            resume = bool(graph.get_state(thread).next)  # a crashed run continues where it stopped
            out = graph.invoke(None if resume else {"data": data}, thread)
    except Exception as e:  # noqa: BLE001 (counted: a poison document must not loop forever)
        if is_transient(e):  # the provider is down, not the document: wait, never dead-letter
            conn.execute(
                "UPDATE docs.documents SET status = 'RETRY_LATER' WHERE document_id = %s", (doc,)
            )
            raise
        attempts = conn.execute(
            "UPDATE docs.documents SET attempts = attempts + 1 WHERE document_id = %s"
            " RETURNING attempts",
            (doc,),
        ).fetchone()[0]
        if attempts >= MAX_ATTEMPTS:
            return dead_letter(
                conn, queue, record | {"attempts": attempts}, f"{type(e).__name__}: {e}"
            )
        raise
    if "__interrupt__" in out:
        conn.execute(
            """INSERT INTO docs.review_queue (document_id, thread_id, doc_type, checks, notice)
               VALUES (%s, %s, %s, %s::jsonb, %s::jsonb) ON CONFLICT (document_id) DO NOTHING""",
            (
                doc,
                f"extract:{doc}",
                out.get("doc_type"),
                json.dumps(out.get("checks", [])),
                json.dumps(out.get("notice", {}), default=str),
            ),
        )
        status = "IN_REVIEW"
    else:
        status = OUTCOME.get(str(out.get("status")), str(out.get("status")))
    conn.execute("UPDATE docs.documents SET status = %s WHERE document_id = %s", (status, doc))
    return status


def is_transient(e: Exception) -> bool:
    """Model-gateway and network errors (LiteLLM retried and fell back already)."""
    return type(e).__module__.split(".")[0] in {"litellm", "openai", "httpx", "httpcore"}


def dead_letter(conn: Any, queue: Any, record: dict[str, Any], error: str) -> str:
    queue.publish(record | {"error": error[:500]}, dead_letter=True)
    conn.execute(
        "UPDATE docs.documents SET status = 'FAILED_TO_PARSE' WHERE document_id = %s",
        (record["document_id"],),
    )
    return "FAILED_TO_PARSE"


def main() -> None:  # pragma: no cover (needs Kafka, the bucket, Postgres and the gateway)
    import psycopg
    from langgraph.checkpoint.postgres import PostgresSaver

    from tessera_agents.documents.queue import KafkaQueue
    from tessera_agents.documents.store import S3DocumentStore
    from tessera_agents.evals.records import assert_passing
    from tessera_agents.graphs.extraction import GatewayExtractor, build
    from tessera_agents.intake import DDL
    from tessera_agents.tracing import PgRunRecorder
    from tessera_core.credit.posting import DDL as POSTING_DDL
    from tessera_core.credit.posting import post_event
    from tessera_core.ops_db import dsn

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--once", action="store_true", help="drain the topic, then exit")
    args = parser.parse_args()
    queue, store = KafkaQueue(), S3DocumentStore()
    with (
        psycopg.connect(dsn(), autocommit=True) as conn,
        PostgresSaver.from_conn_string(dsn()) as saver,
    ):
        conn.execute(DDL)
        conn.execute(POSTING_DDL)
        saver.setup()
        assert_passing(conn, ["extraction"])  # P13 §10: no passing eval, no worker
        current: dict[str, str] = {}

        def poster(n: Any, loan_id: str, basis: str) -> None:
            post_event(conn, n, loan_id, current["doc"], basis)

        graph = build(GatewayExtractor(), load_loans(), checkpointer=saver, poster=poster)
        recorder, idle = PgRunRecorder(conn), 0
        while True:
            record = queue.receive(timeout_s=5)
            if record is None:
                idle += 1
                if args.once and idle >= 2:
                    return
                continue
            idle, current["doc"] = 0, record["document_id"]
            try:
                status = handle(conn, store, queue, graph, record, recorder)
            except Exception as e:  # noqa: BLE001 (not acked: delivered again)
                print(
                    f"{record['document_id'][:12]}: retry ({type(e).__name__}: {e})",
                    file=sys.stderr,
                )
                queue.nack()
                time.sleep(BACKOFF_S)
                continue
            queue.ack()
            print(f"{record['document_id'][:12]} {record['file_name']}: {status}", flush=True)


if __name__ == "__main__":
    main()

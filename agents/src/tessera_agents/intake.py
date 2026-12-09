"""Document intake (P10 step 6; deep dive §2): every notice gets one row, however often it arrives.

Delivery is at-least-once (a worker can crash after the work and before the ack), so the key is
the CONTENT: document_id = SHA-256 of the bytes, inserted with ON CONFLICT DO NOTHING. The same
PDF dropped twice is one row; the same notice re-sent as different bytes is caught later by the
duplicate-event rule (V9). Postgres docs.documents is the operational copy the worker and the ops
console use; spark_jobs.ingest.documents_to_bronze lands it append-only in bronze.documents.
"""

import hashlib
from dataclasses import dataclass
from email import message_from_bytes
from pathlib import Path
from typing import Any

DDL = """
CREATE SCHEMA IF NOT EXISTS docs;
CREATE TABLE IF NOT EXISTS docs.documents (
    document_id  text PRIMARY KEY,               -- SHA-256 of the raw bytes: the idempotency key
    s3_uri       text,                           -- the locked documents bucket (when configured)
    file_name    text NOT NULL,
    content_type text NOT NULL,                  -- application/pdf, message/rfc822
    channel      text NOT NULL CHECK (channel IN ('OBJECT_DROP', 'MAILBOX')),
    sender       text,
    subject      text,
    message_id   text,
    size_bytes   bigint NOT NULL,
    status       text NOT NULL DEFAULT 'RECEIVED',
    received_at  timestamptz NOT NULL DEFAULT now()
);
-- L3c: the worker's failure count; three failures dead-letter the document (FAILED_TO_PARSE)
ALTER TABLE docs.documents ADD COLUMN IF NOT EXISTS attempts int NOT NULL DEFAULT 0;
"""


@dataclass(frozen=True)
class Intake:
    document_id: str
    inserted: bool  # False: already known (a redelivery or a second drop of the same bytes)


def describe(data: bytes, file_name: str) -> dict[str, Any]:
    """Metadata from the bytes alone: content type, channel and email headers."""
    is_email = file_name.endswith(".eml") or data[:5] != b"%PDF-"
    meta: dict[str, Any] = {
        "document_id": hashlib.sha256(data).hexdigest(),
        "file_name": file_name,
        "content_type": "message/rfc822" if is_email else "application/pdf",
        "channel": "MAILBOX" if is_email else "OBJECT_DROP",
        "size_bytes": len(data),
        "sender": None,
        "subject": None,
        "message_id": None,
    }
    if is_email:
        msg = message_from_bytes(data)
        meta |= {"sender": msg["From"], "subject": msg["Subject"], "message_id": msg["Message-ID"]}
    return meta


def ingest(conn: Any, data: bytes, file_name: str, s3_uri: str | None = None) -> Intake:
    meta = describe(data, file_name) | {"s3_uri": s3_uri}
    cur = conn.execute(
        """INSERT INTO docs.documents (document_id, s3_uri, file_name, content_type, channel,
                                       sender, subject, message_id, size_bytes)
           VALUES (%(document_id)s, %(s3_uri)s, %(file_name)s, %(content_type)s, %(channel)s,
                   %(sender)s, %(subject)s, %(message_id)s, %(size_bytes)s)
           ON CONFLICT (document_id) DO NOTHING""",
        meta,
    )
    return Intake(meta["document_id"], cur.rowcount == 1)


def drop(conn: Any, store: Any, queue: Any, data: bytes, file_name: str) -> Intake:
    """The one way in (object drop and mailbox alike): store the bytes write-once, register them,
    then announce them. Re-dropping the same bytes stores, registers and announces nothing new."""
    from tessera_agents.documents.queue import event

    stored = store.put(data, file_name)
    result = ingest(conn, data, file_name, f"s3://{stored.bucket}/{stored.key}")
    if result.inserted:
        meta = describe(data, file_name)
        queue.publish(event(stored, len(data), meta["content_type"], meta["channel"], file_name))
    return result


def main() -> None:  # pragma: no cover (needs the ops database)
    import argparse
    import os

    import psycopg

    parser = argparse.ArgumentParser(description="drop notices into intake (idempotent by content)")
    parser.add_argument("--dir", type=Path, required=True)
    args = parser.parse_args()
    dsn = (
        os.environ.get("TESSERA_OPS_DSN")
        or f"postgresql://ops:{os.environ['TESSERA_PG_OPS_PASSWORD']}@localhost:5432/ops"
    )
    new = seen = 0
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(DDL)
        for path in sorted(p for p in args.dir.iterdir() if p.suffix in (".pdf", ".eml")):
            result = ingest(conn, path.read_bytes(), path.name)
            new, seen = new + result.inserted, seen + (not result.inserted)
    print(f"{args.dir}: {new} new documents, {seen} already known")


if __name__ == "__main__":
    main()

"""Mailbox intake (P10 deep dive §2): unread Mailpit messages -> the documents bucket, then read.

    python -m tessera_agents.documents.mail_poller [--loop]

Each message's raw .eml goes through intake.drop(), the same path as a dropped PDF, so there is
one pipeline. Order matters: mark read only after the drop committed. A crash in between means
the message is dropped again next poll, and the content hash makes that a no-op.
"""

import argparse
import time
from typing import Any

MAILPIT = "http://localhost:8025"


def poll(conn: Any, store: Any, queue: Any, http: Any, api: str = MAILPIT) -> int:
    from tessera_agents.intake import drop

    unread = [m for m in http.get(f"{api}/api/v1/messages").json()["messages"] if not m["Read"]]
    for m in unread:
        raw = http.get(f"{api}/api/v1/message/{m['ID']}/raw").content
        drop(conn, store, queue, raw, f"{m['ID']}.eml")
        http.put(f"{api}/api/v1/messages", json={"IDs": [m["ID"]], "Read": True})
    return len(unread)


def main() -> None:  # pragma: no cover (needs Mailpit, the bucket, Kafka and Postgres)
    import os

    import httpx
    import psycopg

    from tessera_agents.documents.queue import KafkaQueue
    from tessera_agents.documents.store import S3DocumentStore
    from tessera_agents.intake import DDL
    from tessera_core.ops_db import dsn

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--loop", action="store_true", help="poll every 30 s")
    args = parser.parse_args()
    api = os.environ.get("TESSERA_MAILPIT_API", MAILPIT)
    store, queue = S3DocumentStore(), KafkaQueue(group="mail-poller")
    store.ensure_bucket()
    with psycopg.connect(dsn(), autocommit=True) as conn, httpx.Client(timeout=30) as http:
        conn.execute(DDL)
        while True:
            print(f"mailbox: {poll(conn, store, queue, http, api)} new messages", flush=True)
            if not args.loop:
                return
            time.sleep(30)


if __name__ == "__main__":
    main()

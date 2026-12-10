"""Object-drop intake: put every PDF of a folder into the documents bucket and announce it.

    python -m tessera_agents.documents.drop data/sim/notices/2026-03-16

The local stand-in for "the agent bank uploads to our bucket". Re-running is a no-op per file.
PDFs only: emailed notices arrive through the mailbox (mail_poller), whose copy carries transport
headers, so dropping the simulator's .eml as well would register the same notice twice.
"""

import argparse
from pathlib import Path


def main() -> None:  # pragma: no cover (needs the bucket, Kafka and Postgres)
    import psycopg

    from tessera_agents.documents.queue import KafkaQueue
    from tessera_agents.documents.store import S3DocumentStore
    from tessera_agents.intake import DDL, drop
    from tessera_core.ops_db import dsn

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("dir", type=Path)
    args = parser.parse_args()
    if not args.dir.is_dir():  # e.g. a day with no notices on the loan schedule
        print(f"{args.dir}: no such folder, nothing to drop")
        return
    store, queue = S3DocumentStore(), KafkaQueue(group="document-drop")
    store.ensure_bucket()
    new = seen = 0
    with psycopg.connect(dsn(), autocommit=True) as conn:
        conn.execute(DDL)
        for path in sorted(p for p in args.dir.iterdir() if p.suffix == ".pdf"):
            inserted = drop(conn, store, queue, path.read_bytes(), path.name).inserted
            new, seen = new + inserted, seen + (not inserted)
    print(f"{args.dir}: {new} stored and announced, {seen} already known")


if __name__ == "__main__":
    main()

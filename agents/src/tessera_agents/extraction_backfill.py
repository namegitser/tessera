"""doc_extraction_backfill: re-run extraction over stored documents after a prompt or model change
(P10 deep dive §12, step 25).

    PYTHONPATH=pipelines python -m tessera_agents.extraction_backfill --mode SHADOW \
        --from 2026-03-23 --to 2026-03-23 [--doc-type RATE_RESET] [--status POSTED] \
        [--expect-prompt-version <sha16>]

Each document is re-extracted from its locked original on a new thread
extract:<document_id>:<backfill_id> and compared, field by field, with the extraction the
platform holds (the document's own thread). One row per document goes to docs.backfill_results.

SHADOW changes nothing, so it may run an unqualified prompt: it is how you try one on real
documents. APPLY needs a passing eval (P13 §10) and never rewrites history:
- a document not posted yet (in review, retry, failed) is re-run through the real path: it posts
  if code says so (ADR 0012), else its review item is replaced by the new paused run;
- a POSTED document whose values changed is reported CORRECTION_REQUIRED and left alone: a
  correction is a new bitemporal version that a human approves, not an overwrite.
"""

import argparse
import sys
import uuid
from datetime import date
from decimal import Decimal, InvalidOperation
from typing import Any

UNPOSTED = {"RECEIVED", "IN_REVIEW", "RETRY_LATER", "FAILED_TO_PARSE"}


def _value(v: Any) -> str:
    """Compare numbers as numbers ("14281.940" == "14281.94") and everything else as text."""
    try:
        return str(Decimal(str(v)).normalize())
    except (InvalidOperation, ValueError):
        return str(v)


def diff(before: dict[str, Any] | None, after: dict[str, Any]) -> dict[str, Any]:
    """Field -> {before, after} for every extracted field that differs (evidence quotes aside)."""
    before = before or {}
    fields = (set(before) | set(after)) - {"evidence"}
    return {
        f: {"before": before.get(f), "after": after.get(f)}
        for f in sorted(fields)
        if _value(before.get(f)) != _value(after.get(f))
    }


def route(out: dict[str, Any]) -> str:
    if "__interrupt__" in out:
        return "REVIEW"
    return "OTHER" if out.get("status") == "OTHER" else "POST"


def backfill_one(
    conn: Any,
    store: Any,
    make_graph: Any,
    doc: dict[str, Any],
    mode: str,
    backfill_id: str,
    versions: tuple[str, str],
) -> dict[str, Any]:
    """doc: document_id, key, status (current), previous (the held notice or None)."""
    import json

    live = mode == "APPLY" and doc["status"] in UNPOSTED  # only these may post or re-queue
    graph = make_graph(doc["document_id"] if live else None)
    thread = f"extract:{doc['document_id']}:{backfill_id}"
    out = graph.invoke({"data": store.get(doc["key"])}, {"configurable": {"thread_id": thread}})
    changes = diff(doc["previous"], out.get("notice") or {})
    new_route, action = route(out), "NONE"
    if mode == "APPLY" and changes:
        if not live:
            action = "CORRECTION_REQUIRED"
        elif new_route == "REVIEW":
            conn.execute(
                """INSERT INTO docs.review_queue (document_id, thread_id, doc_type, checks, notice)
                   VALUES (%s, %s, %s, %s::jsonb, %s::jsonb)
                   ON CONFLICT (document_id) DO UPDATE SET thread_id = EXCLUDED.thread_id,
                       checks = EXCLUDED.checks, notice = EXCLUDED.notice, status = 'IN_REVIEW'""",
                (
                    doc["document_id"],
                    thread,
                    out.get("doc_type"),
                    json.dumps(out.get("checks", [])),
                    json.dumps(out.get("notice", {}), default=str),
                ),
            )
            action = "REVIEW_REPLACED"
        elif new_route == "POST":
            conn.execute(
                "UPDATE docs.review_queue SET status = 'SUPERSEDED' WHERE document_id = %s",
                (doc["document_id"],),
            )
            action = "POSTED"
        if action in ("REVIEW_REPLACED", "POSTED"):
            conn.execute(
                "UPDATE docs.documents SET status = %s WHERE document_id = %s",
                ("IN_REVIEW" if action == "REVIEW_REPLACED" else "POSTED", doc["document_id"]),
            )
    result = {
        "backfill_id": backfill_id,
        "document_id": doc["document_id"],
        "mode": mode,
        "prompt_version": versions[0],
        "graph_version": versions[1],
        "previous_status": doc["status"],
        "new_route": new_route,
        "changed": bool(changes),
        "diffs": changes,
        "action": action,
    }
    conn.execute(
        """INSERT INTO docs.backfill_results (backfill_id, document_id, mode, prompt_version,
               graph_version, previous_status, new_route, changed, diffs, action)
           VALUES (%(backfill_id)s, %(document_id)s, %(mode)s, %(prompt_version)s,
                   %(graph_version)s, %(previous_status)s, %(new_route)s, %(changed)s,
                   %(diffs)s::jsonb, %(action)s)""",
        result | {"diffs": json.dumps(changes, default=str)},
    )
    return result


def select(
    conn: Any,
    held: Any,
    start: date,
    end: date,
    doc_type: str | None,
    status: str | None,
) -> list[dict[str, Any]]:
    """Stored documents in the window; `held(document_id)` returns the original thread's values."""
    rows = conn.execute(
        """SELECT document_id, s3_uri, status FROM docs.documents
           WHERE s3_uri IS NOT NULL AND received_at::date BETWEEN %s AND %s
             AND (%s::text IS NULL OR status = %s) ORDER BY received_at""",
        (start, end, status, status),
    ).fetchall()
    out = []
    for document_id, uri, current in rows:
        values = held(document_id)
        if doc_type and values.get("doc_type") != doc_type:
            continue
        key = uri.split("/", 3)[3]  # s3://bucket/key
        out.append(
            {
                "document_id": document_id,
                "key": key,
                "status": current,
                "previous": values.get("notice"),
            }
        )
    return out


def main() -> None:  # pragma: no cover (needs the bucket, Postgres and the gateway)
    import psycopg
    from langgraph.checkpoint.postgres import PostgresSaver

    from tessera_agents.documents.store import S3DocumentStore
    from tessera_agents.evals.records import assert_passing, graph_version, prompt_version
    from tessera_agents.extraction_worker import load_loans
    from tessera_agents.graphs.extraction import GatewayExtractor, build
    from tessera_core.credit.posting import post_event
    from tessera_core.ops_db import dsn

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--mode", choices=["SHADOW", "APPLY"], required=True)
    parser.add_argument("--from", dest="start", type=date.fromisoformat, required=True)
    parser.add_argument("--to", dest="end", type=date.fromisoformat, required=True)
    parser.add_argument("--doc-type")
    parser.add_argument("--status")
    parser.add_argument("--expect-prompt-version", help="refuse to run another prompt than this")
    args = parser.parse_args()
    versions = (prompt_version("extraction"), graph_version("extraction"))
    if args.expect_prompt_version and args.expect_prompt_version != versions[0]:
        sys.exit(f"prompt version is {versions[0]}, expected {args.expect_prompt_version}")
    backfill_id = uuid.uuid4().hex[:8]
    store, loans, extractor = S3DocumentStore(), load_loans(), GatewayExtractor()
    with (
        psycopg.connect(dsn(), autocommit=True) as conn,
        PostgresSaver.from_conn_string(dsn()) as saver,
    ):
        saver.setup()
        if args.mode == "APPLY":
            assert_passing(conn, ["extraction"])
        reader = build(extractor, loans, checkpointer=saver)

        def held(document_id: str) -> dict[str, Any]:
            state = reader.get_state({"configurable": {"thread_id": f"extract:{document_id}"}})
            return dict(state.values or {})

        def make_graph(posting_document: str | None) -> Any:
            def poster(n: Any, loan_id: str, basis: str) -> None:
                post_event(conn, n, loan_id, str(posting_document), basis)

            return build(
                extractor, loans, checkpointer=saver, poster=poster if posting_document else None
            )

        docs = select(conn, held, args.start, args.end, args.doc_type or None, args.status or None)
        results, failed = [], []
        for d in docs:  # one bad document is reported, not the end of the backfill
            try:
                results.append(
                    backfill_one(conn, store, make_graph, d, args.mode, backfill_id, versions)
                )
            except Exception as e:  # noqa: BLE001
                failed.append(f"{d['document_id'][:12]}: {type(e).__name__}: {e}"[:200])
    changed = [r for r in results if r["changed"]]
    print(
        f"backfill {backfill_id} ({args.mode}, prompt {versions[0]}):"
        f" {len(results)} documents, {len(changed)} changed"
    )
    for r in changed:
        print(f"  {r['document_id'][:12]} {r['action']}: {', '.join(r['diffs'])}")
    for f in failed:
        print(f"  FAILED {f}", file=sys.stderr)
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()

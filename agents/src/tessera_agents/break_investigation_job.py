"""The eod_close `investigate_breaks` task (P10 deep dive §7, steps 21-22).

    PYTHONPATH=pipelines python -m tessera_agents.break_investigation_job --date 2026-03-17

For each OPEN position-quantity break of the date not investigated before, start thread
`break:{break_id}` (Postgres checkpointer): hypotheses -> evidence -> confirmation in code ->
proposal -> pause for a human. The proposal goes to ops.break_proposals (status PROPOSED_FIX);
the console's decision resumes the same thread. Nothing here writes to the books.

Non-blocking like the NAV review: a failure exits SKIPPED (4); each break's run is in agent.runs.
"""

import argparse
import json
import os
import sys
from datetime import date
from typing import Any

from tessera_agents.graphs.break_investigation import build
from tessera_agents.tools.breaks import GoldBreakFacts

SKIPPED = 4


class NoEngine:
    """The investigation never executes: execution happens only after a human approves."""

    def execute(
        self, proposal: dict[str, Any], idempotency_key: str, approver: str
    ) -> dict[str, Any]:
        raise RuntimeError("no execution before approval")


def thread_id(break_id: str) -> str:
    return f"break:{break_id}"


def run(
    conn: Any, facts: GoldBreakFacts, day: date, checkpointer: Any, recorder: Any = None
) -> dict[str, int]:
    from tessera_agents.tracing import agent_run

    graph = build(facts, facts, NoEngine(), checkpointer=checkpointer)
    breaks = facts.open_breaks(day)
    known = {
        r[0]
        for r in conn.execute(
            "SELECT break_id FROM ops.break_proposals WHERE break_id = ANY(%s)",
            ([b["break_id"] for b in breaks],),
        ).fetchall()
    }
    counts = {"proposed": 0, "already": 0}
    for brk in breaks:
        if brk["break_id"] in known:  # one investigation per break: a rerun changes nothing
            counts["already"] += 1
            continue
        tid = thread_id(brk["break_id"])
        with agent_run("break_investigation", brk["break_id"], day, None, recorder) as r:
            out = graph.invoke({"brk": brk}, {"configurable": {"thread_id": tid}})
            proposal = out["__interrupt__"][0].value["proposal"]
            conn.execute(
                """INSERT INTO ops.break_proposals
                       (break_id, business_date, thread_id, cause, proposal, run_id)
                   VALUES (%s, %s, %s, %s, %s::jsonb, %s) ON CONFLICT (break_id) DO NOTHING""",
                (brk["break_id"], day, tid, proposal["cause"], json.dumps(proposal), r.run_id),
            )
        counts["proposed"] += 1
    return counts


def main() -> None:  # pragma: no cover (needs the lakehouse and Postgres)
    import psycopg
    from langgraph.checkpoint.postgres import PostgresSaver

    from tessera_agents.tracing import PgRunRecorder
    from tessera_core.queries.backend import IcebergBackend

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    dsn = (
        os.environ.get("TESSERA_OPS_DSN")
        or f"postgresql://ops:{os.environ['TESSERA_PG_OPS_PASSWORD']}@localhost:5432/ops"
    )
    try:
        with (
            psycopg.connect(dsn, autocommit=True) as conn,
            PostgresSaver.from_conn_string(dsn) as saver,
        ):
            saver.setup()
            counts = run(
                conn, GoldBreakFacts(IcebergBackend()), args.date, saver, PgRunRecorder(conn)
            )
    except Exception as e:  # noqa: BLE001 (non-blocking by design: report, never fail the close)
        print(f"break investigation skipped: {type(e).__name__}: {e}", file=sys.stderr)
        sys.exit(SKIPPED)
    print(f"{args.date}: {counts['proposed']} proposals, {counts['already']} already investigated")


if __name__ == "__main__":
    main()

"""The eod_close `nav_review_agent` task (P10 deep dive §6, step 19): draft the NAV memo.

    python -m tessera_agents.nav_review_job --date 2026-03-16 [--fund TSR-MASTER]

Reads the latest NAV version of the date, runs the review (deterministic floor, LLM memo,
faithfulness check), saves the memo to ops.nav_memos and opens the DRAFT sign-off row with the
memo's recommendation. A human then reviews and signs off in the ops console.

Non-blocking: agents never hold up NAV (Tech Doc 18.3). Any failure exits SKIPPED (4), which the
DAG turns into a skipped task; the console then shows the NAV with "no memo". The run is still
recorded in agent.runs with status ERROR, so a failing agent is visible, not silent.
"""

import argparse
import json
import os
import sys
from datetime import date
from pathlib import Path
from typing import Any

from tessera_agents.graphs.nav_review import ORDER, Memo, review
from tessera_agents.tools.nav import GoldNavData

PROMPT = Path(__file__).resolve().parents[2] / "prompts" / "nav_memo.md"
SKIPPED = 4


class GatewayMemoWriter:
    """The memo's prose, from the model behind tessera-large; the floor stays code's."""

    def write(self, tool_results: dict[str, Any], floor: str, avoid: list[str]) -> dict[str, str]:
        from tessera_agents.gateway.client import complete
        from tessera_agents.graphs.extraction import _strip_fences

        hint = (
            f"- Your previous draft used numbers found in no tool result: {', '.join(avoid)}. "
            "Remove them or replace them with a number from the results.\n"
            if avoid
            else ""
        )
        prompt = PROMPT.read_text().format(
            floor=floor, avoid=hint, tool_results=json.dumps(tool_results, default=str, indent=1)
        )
        reply = complete(
            "tessera-large",
            [{"role": "user", "content": prompt}],
            response_format={"type": "json_object"},
        )
        data = json.loads(_strip_fences(reply))
        recommendation = data.get("recommendation")
        return {
            "recommendation": recommendation
            if recommendation in ORDER
            else "HOLD",  # unknown: strict
            "body": str(data.get("body", "")),
        }


def save(conn: Any, fund: str, day: date, nav_version: int, memo: Memo, run_id: str) -> None:
    """One memo per NAV version (a re-run replaces a memo nobody has acted on yet)."""
    conn.execute(
        """INSERT INTO ops.nav_memos (business_date, book_id, nav_version, recommendation, floor,
                                      body, faithfulness_ok, unsupported_numbers, evidence, run_id)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
           ON CONFLICT (business_date, book_id, nav_version) DO UPDATE SET
               recommendation = EXCLUDED.recommendation, floor = EXCLUDED.floor,
               body = EXCLUDED.body, faithfulness_ok = EXCLUDED.faithfulness_ok,
               unsupported_numbers = EXCLUDED.unsupported_numbers, evidence = EXCLUDED.evidence,
               run_id = EXCLUDED.run_id, created_at = now()""",
        (
            day,
            fund,
            nav_version,
            memo.recommendation,
            memo.floor,
            memo.body,
            memo.faithfulness_ok,
            memo.unsupported_numbers,
            json.dumps(memo.evidence),
            run_id,
        ),
    )
    conn.execute(  # the sign-off row; a row a maker already reviewed keeps its recommendation
        """INSERT INTO ops.nav_signoffs (business_date, book_id, nav_version, recommendation)
           VALUES (%s, %s, %s, %s)
           ON CONFLICT (business_date, book_id, nav_version) DO UPDATE
               SET recommendation = EXCLUDED.recommendation
               WHERE ops.nav_signoffs.status = 'DRAFT'""",
        (day, fund, nav_version, memo.recommendation),
    )


def run(
    conn: Any, data: GoldNavData, writer: Any, fund: str, day: date, recorder: Any = None
) -> Memo:
    from tessera_agents.tracing import agent_run

    nav_version = data.nav(fund, day.isoformat())["nav_version"]
    with agent_run("nav_review", f"{fund}/v{nav_version}", day, PROMPT.name, recorder) as r:
        memo = review(data, writer, fund, day.isoformat())
        save(conn, fund, day, nav_version, memo, r.run_id)
    return memo


def main() -> None:  # pragma: no cover (needs the lakehouse, Postgres and the gateway)
    import psycopg

    from tessera_agents.tracing import PgRunRecorder
    from tessera_core.queries import BOOKS
    from tessera_core.queries.backend import IcebergBackend

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--fund", default="TSR-MASTER")
    args = parser.parse_args()
    dsn = (
        os.environ.get("TESSERA_OPS_DSN")
        or f"postgresql://ops:{os.environ['TESSERA_PG_OPS_PASSWORD']}@localhost:5432/ops"
    )
    try:
        data = GoldNavData(IcebergBackend(), {b for b, f in BOOKS.items() if f == args.fund})
        with psycopg.connect(dsn, autocommit=True) as conn:
            recorder = PgRunRecorder(conn)  # a production task: always in agent.runs
            memo = run(conn, data, GatewayMemoWriter(), args.fund, args.date, recorder)
    except Exception as e:  # noqa: BLE001 (non-blocking by design: report, never fail the close)
        print(f"nav review skipped: {type(e).__name__}: {e}", file=sys.stderr)
        sys.exit(SKIPPED)
    print(
        f"{args.fund} {args.date}: {memo.recommendation}"
        f" (floor {memo.floor}, faithful {memo.faithfulness_ok})"
    )


if __name__ == "__main__":
    main()

"""Restatement requests: the work queue between the late-trade listener and the restatement DAG
(P06 step 19; deep dive §13; table meta.restatement_requests in the ops database).

    python -m spark_jobs.ops.restatement_requests claim   --run-id R   # PENDING -> RUNNING (R)
    python -m spark_jobs.ops.restatement_requests restate --run-id R   # Spark: dates in order
    python -m spark_jobs.ops.restatement_requests finish  --run-id R   # RUNNING (R) -> DONE

`restate` re-checks every closed date from the earliest late trade date onwards, IN ORDER
(positions roll forward, so D+1 depends on D; never in parallel). Each date goes through P03's
run_restatement: the chain re-runs in an Iceberg branch, the diff against the published NAV is
recorded in accounting.restatements, and materiality decides CORRECT_FORWARD vs RESTATE. Nothing
is published without a human: approve=False, the reissue decision stays with the sign-off
(Domain Doc 13.7). Dates whose NAV is still a draft are skipped: the next close picks the trade up.
"""

import argparse
import hashlib
from collections.abc import Iterable
from datetime import UTC, date, datetime

from spark_jobs.common.incidents import apply_ddl, ops_dsn


def request_id(trade_id: str, version: int) -> str:
    return hashlib.sha256(f"{trade_id}|{version}".encode()).hexdigest()[:32]


def affected_dates(trade_dates: Iterable[date], nav_dates: Iterable[date]) -> list[date]:
    """Pure: every date with a NAV on or after the earliest late trade date, ascending."""
    dates = list(trade_dates)
    if not dates:
        return []
    first = min(dates)
    return sorted({d for d in nav_dates if d >= first})


def record_request(dsn: str, trade_id: str, version: int, trade_date: date) -> str | None:
    """Insert the request; its id if it is new, None if this trade version was already queued."""
    import psycopg

    with psycopg.connect(dsn) as conn:
        apply_ddl(conn)
        row = conn.execute(
            """
            INSERT INTO meta.restatement_requests (request_id, trade_id, trade_version, trade_date)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (trade_id, trade_version) DO NOTHING
            RETURNING request_id
            """,
            (request_id(trade_id, version), trade_id, version, trade_date),
        ).fetchone()
    return str(row[0]) if row else None


def claim(dsn: str, run_id: str) -> list[date]:
    """Take every PENDING request for this DAG run; returns their trade dates."""
    import psycopg

    with psycopg.connect(dsn) as conn:
        apply_ddl(conn)
        rows = conn.execute(
            "UPDATE meta.restatement_requests SET status = 'RUNNING', dag_run_id = %s "
            "WHERE status = 'PENDING' RETURNING trade_date",
            (run_id,),
        ).fetchall()
    return [r[0] for r in rows]


def claimed_dates(dsn: str, run_id: str) -> list[date]:
    import psycopg

    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            "SELECT trade_date FROM meta.restatement_requests WHERE dag_run_id = %s", (run_id,)
        ).fetchall()
    return [r[0] for r in rows]


def finish(dsn: str, run_id: str) -> int:
    import psycopg

    with psycopg.connect(dsn) as conn:
        done = conn.execute(
            "UPDATE meta.restatement_requests SET status = 'DONE' "
            "WHERE dag_run_id = %s AND status = 'RUNNING'",
            (run_id,),
        )
    return done.rowcount


def restate(dsn: str, run_id: str) -> None:
    """Spark: run_restatement for each affected signed-off date, in order."""
    from spark_jobs.common.spark_session import build_session
    from spark_jobs.engines.run_restatement import run_restatement
    from tessera_core.settings import Settings

    spark = build_session(Settings(), "restatement_dag")
    nav = spark.sql(
        "SELECT business_date, max_by(nav_status, nav_version) AS status "
        "FROM tessera.accounting.nav GROUP BY business_date"
    ).collect()
    status = {r.business_date: r.status for r in nav}
    for d in affected_dates(claimed_dates(dsn, run_id), status):
        if status[d] != "SIGNED_OFF":
            print(f"{d}: NAV is {status[d]}, not signed off: the next close includes the trade")
            continue
        print(f"{d}: {run_restatement(spark, d, datetime.now(UTC), approve=False)}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("action", choices=["claim", "restate", "finish"])
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    dsn = ops_dsn()
    if args.action == "claim":
        print(f"claimed requests for trade dates {sorted(set(claim(dsn, args.run_id)))}")
    elif args.action == "restate":
        restate(dsn, args.run_id)
    else:
        print(f"{finish(dsn, args.run_id)} request(s) done")


if __name__ == "__main__":
    main()

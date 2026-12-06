"""Raise an incident in ops.incidents (Postgres `ops` database; P06 "Tables", created in P05).

    SEV1 NAV at risk · SEV2 SLO breach or file late/rejected · SEV3 warning (blueprint §14.4)

The id is sha256(dag_id | business_date | check_name), truncated: a retry or re-run of the same
check for the same date updates the same incident (occurrences + 1, latest summary) instead of
opening a duplicate; a RESOLVED incident that happens again is reopened.

Transactional outbox (P06 step 12): the incident row and an ops.outbox row carrying the whole
incident are written in ONE transaction; spark_jobs.ops.incident_relay publishes the outbox to
Kafka ops.incidents.v1. Postgres and Kafka never disagree about which incidents exist.

    python -m spark_jobs.common.incidents --date D --check C --severity SEV2 --summary "..."
    (used by Airflow's failure callback, which runs outside Tessera's venv)
"""

import argparse
import hashlib
import json
import os
from collections.abc import Sequence
from datetime import date
from pathlib import Path
from typing import Any

from spark_jobs.common.run_context import airflow_ids

DDL_DIR = Path(__file__).resolve().parents[3] / "infra" / "docker" / "postgres" / "ops"
TOPIC = "ops.incidents.v1"


def apply_ddl(conn: Any) -> None:
    """Every ops migration, in file order; each is idempotent (CREATE ... IF NOT EXISTS)."""
    for path in sorted(DDL_DIR.glob("*.sql")):
        conn.execute(path.read_text(encoding="utf-8"))


def incident_id(dag_id: str, business_date: date, check_name: str) -> str:
    return hashlib.sha256(f"{dag_id}|{business_date}|{check_name}".encode()).hexdigest()[:32]


def ops_dsn() -> str:
    """TESSERA_OPS_DSN, else built from TESSERA_PG_OPS_PASSWORD (.env) for the local stack."""
    if "TESSERA_OPS_DSN" in os.environ:
        return os.environ["TESSERA_OPS_DSN"]
    password = os.environ.get("TESSERA_PG_OPS_PASSWORD")
    if not password:
        raise SystemExit("set TESSERA_PG_OPS_PASSWORD (.env): incidents must be recorded")
    return f"postgresql://ops:{password}@localhost:5432/ops"


def raise_incident(
    dsn: str,
    business_date: date,
    check_name: str,
    severity: str,
    summary: str,
    dag_id: str | None = None,
    check_family: str | None = None,
    affected_datasets: Sequence[str] = (),
    task_id: str | None = None,
    run_id: str | None = None,
    dq_result_ids: Sequence[str] = (),
    details_url: str | None = None,
) -> str:
    """Open the incident, or count another occurrence of it, plus its outbox row; returns its id.

    dag_id/task_id/run_id default to the Airflow task running this job (p05_files outside it)."""
    import psycopg  # imported here: pure specs need no driver
    from psycopg.rows import dict_row

    ids = airflow_ids()
    dag_id = dag_id or ids["dag_id"] or "p05_files"
    iid = incident_id(dag_id, business_date, check_name)
    with psycopg.connect(dsn, row_factory=dict_row) as conn:  # one transaction
        apply_ddl(conn)
        row = conn.execute(
            """
            INSERT INTO ops.incidents (incident_id, severity, business_date, dag_id, task_id,
                                       run_id, check_name, check_family, affected_datasets,
                                       summary, details_url, dq_result_ids)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (incident_id) DO UPDATE
              SET occurrences = ops.incidents.occurrences + 1, summary = EXCLUDED.summary,
                  severity = EXCLUDED.severity, run_id = EXCLUDED.run_id,
                  task_id = EXCLUDED.task_id, dq_result_ids = EXCLUDED.dq_result_ids,
                  details_url = EXCLUDED.details_url, updated_at = now(),
                  status = CASE WHEN ops.incidents.status = 'RESOLVED' THEN 'OPEN'
                                ELSE ops.incidents.status END,
                  resolved_at = CASE WHEN ops.incidents.status = 'RESOLVED' THEN NULL
                                     ELSE ops.incidents.resolved_at END
            RETURNING *
            """,
            (
                iid,
                severity,
                business_date,
                dag_id,
                task_id or ids["task_id"],
                run_id or ids["run_id"],
                check_name,
                check_family,
                list(affected_datasets),
                summary,
                details_url,
                list(dq_result_ids),
            ),
        ).fetchone()
        conn.execute(
            "INSERT INTO ops.outbox (topic, key, payload) VALUES (%s, %s, %s)",
            (TOPIC, iid, json.dumps(row, default=_iso)),
        )
    return iid


def queue_for_review(dsn: str, row: dict[str, Any], keys: Sequence[str]) -> None:
    """A WARN check's offending securities -> ops.price_review_queue (once per date/security)."""
    import psycopg

    with psycopg.connect(dsn) as conn:
        apply_ddl(conn)
        for key in keys:
            conn.execute(
                """
                INSERT INTO ops.price_review_queue (business_date, security_id, check_name,
                                                    dq_result_id)
                VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING
                """,
                (row["business_date"], key, row["check_name"], row["dq_result_id"]),
            )


def _iso(value: Any) -> str:
    """JSON for dates and instants (ISO 8601; the relay turns them back into Avro types)."""
    return str(value.isoformat())


def main() -> None:
    parser = argparse.ArgumentParser(description="Raise (or re-count) one incident")
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--check", required=True)
    parser.add_argument("--severity", required=True, choices=["SEV1", "SEV2", "SEV3"])
    parser.add_argument("--summary", required=True)
    parser.add_argument("--dag-id")
    parser.add_argument("--task-id")
    parser.add_argument("--run-id")
    parser.add_argument("--details-url")
    args = parser.parse_args()
    iid = raise_incident(
        ops_dsn(),
        args.date,
        args.check,
        args.severity,
        args.summary,
        dag_id=args.dag_id,
        task_id=args.task_id,
        run_id=args.run_id,
        details_url=args.details_url,
    )
    print(f"incident {iid} ({args.severity}) recorded for {args.date}")


if __name__ == "__main__":
    main()

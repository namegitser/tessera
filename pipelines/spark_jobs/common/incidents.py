"""Raise an incident in ops.incidents (Postgres `ops` database; P06 "Tables", created in P05).

    SEV1 NAV at risk · SEV2 SLO breach or file late/rejected · SEV3 warning (blueprint §14.4)

The id is sha256(dag_id | business_date | check_name), truncated: a retry or re-run of the same
check for the same date updates the same incident (occurrences + 1, latest summary) instead of
opening a duplicate. Phase 06 adds the transactional outbox that publishes incidents to Kafka.
"""

import hashlib
import os
from collections.abc import Sequence
from datetime import date
from pathlib import Path

DDL = (
    Path(__file__).resolve().parents[3]
    / "infra"
    / "docker"
    / "postgres"
    / "ops"
    / "001_incidents.sql"
)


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
    dag_id: str = "p05_files",
    check_family: str | None = None,
    affected_datasets: Sequence[str] = (),
) -> str:
    """Open the incident, or count another occurrence of it; returns its id."""
    import psycopg  # imported here: pure specs need no driver

    iid = incident_id(dag_id, business_date, check_name)
    with psycopg.connect(dsn) as conn:
        conn.execute(DDL.read_text(encoding="utf-8"))  # idempotent CREATE ... IF NOT EXISTS
        conn.execute(
            """
            INSERT INTO ops.incidents (incident_id, severity, business_date, dag_id, check_name,
                                       check_family, affected_datasets, summary)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (incident_id) DO UPDATE
              SET occurrences = ops.incidents.occurrences + 1, summary = EXCLUDED.summary,
                  updated_at = now()
            """,
            (
                iid,
                severity,
                business_date,
                dag_id,
                check_name,
                check_family,
                list(affected_datasets),
                summary,
            ),
        )
    return iid

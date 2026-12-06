"""ops.incidents writer (P05; P06 "Tables"): deterministic ids, re-runs bump occurrences."""

import os
import uuid
from datetime import date
from typing import Any

import pytest

from spark_jobs.common.incidents import incident_id, raise_incident


def test_incident_id_is_deterministic_and_scoped() -> None:
    a = incident_id("p05_files", date(2026, 3, 16), "schema_drift:pb_alpha_pos")
    assert a == incident_id("p05_files", date(2026, 3, 16), "schema_drift:pb_alpha_pos")
    assert a != incident_id("p05_files", date(2026, 3, 17), "schema_drift:pb_alpha_pos")
    assert len(a) == 32


@pytest.mark.skipif("TESSERA_OPS_DSN" not in os.environ, reason="needs the ops database")
def test_raising_twice_keeps_one_row_with_two_occurrences() -> None:
    import psycopg

    dsn = os.environ["TESSERA_OPS_DSN"]
    check = f"spec:{uuid.uuid4()}"  # unique per run: the table is shared with real incidents
    for _ in range(2):
        raise_incident(dsn, date(2026, 3, 16), check, "SEV3", "spec incident", dag_id="spec")
    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            "SELECT occurrences, status FROM ops.incidents WHERE check_name = %s", (check,)
        ).fetchall()
        conn.execute(
            "DELETE FROM ops.outbox WHERE key IN "
            "(SELECT incident_id FROM ops.incidents WHERE check_name = %s)",
            (check,),
        )
        conn.execute("DELETE FROM ops.incidents WHERE check_name = %s", (check,))
    assert rows == [(2, "OPEN")]


@pytest.mark.skipif("TESSERA_OPS_DSN" not in os.environ, reason="needs the ops database")
def test_incident_idempotent_on_rerun_with_one_outbox_row_per_occurrence() -> None:
    """P06 step 12: a re-run updates the same incident (occurrences = 2) and queues its new state
    for Kafka in the same transaction; a RESOLVED incident that recurs is reopened."""
    import psycopg

    dsn = os.environ["TESSERA_OPS_DSN"]
    check = f"spec:{uuid.uuid4()}"
    iid = raise_incident(dsn, date(2026, 3, 16), check, "SEV1", "gate failed", dag_id="spec")
    raise_incident(dsn, date(2026, 3, 16), check, "SEV1", "gate failed again", dag_id="spec")
    with psycopg.connect(dsn) as conn:
        outbox = conn.execute(
            "SELECT payload->>'occurrences' FROM ops.outbox WHERE key = %s ORDER BY outbox_id",
            (iid,),
        ).fetchall()
        conn.execute("UPDATE ops.incidents SET status = 'RESOLVED' WHERE incident_id = %s", (iid,))
    raise_incident(dsn, date(2026, 3, 16), check, "SEV1", "back again", dag_id="spec")
    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            "SELECT occurrences, status FROM ops.incidents WHERE incident_id = %s", (iid,)
        ).fetchone()
        conn.execute("DELETE FROM ops.outbox WHERE key = %s", (iid,))
        conn.execute("DELETE FROM ops.incidents WHERE incident_id = %s", (iid,))
    assert outbox == [("1",), ("2",)]
    assert row == (3, "OPEN")


@pytest.mark.skipif("TESSERA_OPS_DSN" not in os.environ, reason="needs the ops database")
def test_review_queue_keeps_one_item_per_security_and_check() -> None:
    import psycopg

    from spark_jobs.common.incidents import queue_for_review

    dsn = os.environ["TESSERA_OPS_DSN"]
    check = f"spec:{uuid.uuid4()}"
    row = {"business_date": date(2026, 3, 16), "check_name": check, "dq_result_id": "r1"}
    queue_for_review(dsn, row, ["B"])
    queue_for_review(dsn, row, ["B"])  # the gate re-ran
    with psycopg.connect(dsn) as conn:
        items = conn.execute(
            "SELECT security_id, status FROM ops.price_review_queue WHERE check_name = %s",
            (check,),
        ).fetchall()
        conn.execute("DELETE FROM ops.price_review_queue WHERE check_name = %s", (check,))
    assert items == [("B", "PENDING")]


def test_outbox_payload_encodes_as_the_avro_contract() -> None:
    """The relay turns the JSON payload back into Avro types; the result must fit incident.v1."""
    import io

    import fastavro

    from spark_jobs.ops.incident_relay import encode, parsed_schema, to_record

    payload = {
        "incident_id": "abc", "severity": "SEV1", "status": "OPEN",
        "business_date": "2026-03-16", "dag_id": "eod_close", "task_id": "gate_1_inputs",
        "run_id": None, "check_name": "structure.no_rejected_files", "check_family": "STRUCTURE",
        "affected_datasets": ["tessera.meta.ingestion_manifest"], "summary": "s",
        "details_url": None, "dq_result_ids": ["r1"], "occurrences": 2,
        "created_at": "2026-03-16T15:40:00+00:00", "updated_at": "2026-03-16T15:45:00+00:00",
        "resolved_at": None,
    }  # fmt: skip
    schema = parsed_schema()

    value = encode(to_record(payload), schema, schema_id=7)

    assert value[:5] == b"\x00\x00\x00\x00\x07"  # magic byte + schema id 7
    back: Any = fastavro.schemaless_reader(io.BytesIO(value[5:]), schema)
    assert back["business_date"] == date(2026, 3, 16)
    assert back["occurrences"] == 2 and back["severity"] == "SEV1"

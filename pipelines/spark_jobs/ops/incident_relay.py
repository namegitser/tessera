"""Incident outbox relay: ops.outbox -> Kafka ops.incidents.v1 (P06 step 12; deep dive §11).

    python -m spark_jobs.ops.incident_relay --once     # one batch (Airflow, specs)
    python -m spark_jobs.ops.incident_relay            # loop every 2 s (make incident-relay)

raise_incident wrote each incident and its outbox row in ONE transaction, so an incident exists in
Postgres if and only if it is (or will be) on the topic. Each batch:
  1. takes pg_try_advisory_xact_lock, so two relays never publish concurrently (order holds; the
     same choice as the security master's relay, decision P01-S2: released at commit or crash);
  2. reads unpublished rows in outbox_id order, produces them (Avro, Confluent wire format, key =
     incident_id) and waits for every delivery report;
  3. stamps published_at in the same transaction.
A crash between 2 and 3 re-sends the batch: at-least-once. Consumers dedupe on incident_id +
occurrences, which the payload carries.
"""

import argparse
import io
import json
import struct
import time
from datetime import date, datetime
from pathlib import Path
from typing import Any

TOPIC = "ops.incidents.v1"
SCHEMA = Path(__file__).resolve().parents[3] / "contracts" / "avro" / "ops" / "incident.v1.avsc"
LOCK = 6_060_101  # advisory-lock key of this relay (any constant unique to it)
TIMESTAMPS = ("created_at", "updated_at", "resolved_at")


def to_record(payload: dict[str, Any]) -> dict[str, Any]:
    """The outbox payload (the incident row as JSON) -> the Avro record (dates and instants)."""
    record = dict(payload)
    record["business_date"] = date.fromisoformat(payload["business_date"])
    for k in TIMESTAMPS:
        record[k] = datetime.fromisoformat(payload[k]) if payload.get(k) else None
    record["affected_datasets"] = list(payload.get("affected_datasets") or [])
    record["dq_result_ids"] = list(payload.get("dq_result_ids") or [])
    return record


def encode(record: dict[str, Any], schema: Any, schema_id: int) -> bytes:
    """Confluent wire format: magic byte 0, 4-byte schema id, Avro binary body."""
    import fastavro

    buffer = io.BytesIO()
    fastavro.schemaless_writer(buffer, schema, record)
    return b"\x00" + struct.pack(">I", schema_id) + buffer.getvalue()


def parsed_schema() -> Any:
    import fastavro

    return fastavro.parse_schema(json.loads(SCHEMA.read_text(encoding="utf-8")))


def relay_once(dsn: str, producer: Any, schema: Any, schema_id: int, batch: int = 100) -> int:
    """Publish one batch; returns the rows published (0 if another relay holds the lock)."""
    import psycopg

    with psycopg.connect(dsn) as conn:  # one transaction: commit at the end of the block
        locked = conn.execute("SELECT pg_try_advisory_xact_lock(%s)", (LOCK,)).fetchone()
        if not locked or not locked[0]:
            return 0
        rows = conn.execute(
            "SELECT outbox_id, key, payload FROM ops.outbox "
            "WHERE published_at IS NULL AND topic = %s ORDER BY outbox_id LIMIT %s",
            (TOPIC, batch),
        ).fetchall()
        errors: list[str] = []
        for _, key, payload in rows:
            producer.produce(
                TOPIC,
                key=key.encode(),
                value=encode(to_record(payload), schema, schema_id),
                on_delivery=lambda err, _msg: errors.append(str(err)) if err else None,
            )
        producer.flush(30)
        if errors:  # raising rolls back: nothing is stamped, the next batch re-sends
            raise RuntimeError(f"{len(errors)} incident(s) not delivered: {errors[0]}")
        conn.execute(
            "UPDATE ops.outbox SET published_at = now() WHERE outbox_id = ANY(%s)",
            ([r[0] for r in rows],),
        )
    return len(rows)


def main() -> None:
    import httpx
    from confluent_kafka import Producer

    from spark_jobs.common.incidents import ops_dsn
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--once", action="store_true", help="publish one batch and exit")
    args = parser.parse_args()
    settings = Settings()
    # Producers never register schemas (blueprint §4.2): `make schemas` did, we look the id up.
    schema_id = httpx.get(
        f"{settings.schema_registry_url}/subjects/{TOPIC}-value/versions/latest", timeout=30
    ).json()["id"]
    producer = Producer(
        {"bootstrap.servers": settings.kafka_bootstrap, "acks": "all", "enable.idempotence": True}
    )
    schema, dsn = parsed_schema(), ops_dsn()
    while True:
        sent = relay_once(dsn, producer, schema, schema_id)
        if sent or args.once:
            print(f"published {sent} incident(s) to {TOPIC}")
        if args.once:
            return
        time.sleep(2)


if __name__ == "__main__":
    main()

"""Late-trade listener: trading.trade_events.v1 -> meta.restatement_requests -> Airflow REST API
(P06 step 19; deep dive §13; Tech Doc 18.2 "Kafka event -> Airflow").

    python -m spark_jobs.ops.late_trade_listener          # make late-trade-listener

A trade event is LATE for its trade date D when the broker received it (LogAppendTime, decision
#56) after k(D) = D+1 07:00 IST (ADR 0013): NAV(D) was struck without it. The listener needs no
lakehouse read for that, only the event and the clock rule. Each late (trade_id, version) is
inserted once (unique key); only a NEW row triggers the `restatement` DAG, so a redelivered event
starts nothing. Whether a restatement is needed (NAV signed off? material?) is decided by the DAG.
"""

from collections.abc import Callable
from datetime import UTC, date, datetime
from typing import Any

from spark_jobs.ops.restatement_requests import request_id
from tessera_core.knowledge import cutoff

__all__ = ["handle", "is_late", "request_id"]  # request_id is re-exported for callers

TOPIC = "trading.trade_events.v1"
GROUP = "tessera-late-trade-listener"


def is_late(trade_date: date, received_at: datetime) -> bool:
    return received_at > cutoff(trade_date)


def handle(
    event: dict[str, Any],
    received_at: datetime,
    record: Callable[[str, int, date], str | None],
    trigger: Callable[[date, list[str]], None],
) -> bool:
    """Queue a late event and trigger the DAG if it is new; True if a run was triggered."""
    if not is_late(event["trade_date"], received_at):
        return False
    new_id = record(event["trade_id"], event["version"], event["trade_date"])
    if new_id is None:
        return False
    trigger(event["trade_date"], [new_id])
    return True


def airflow_trigger(api: str, user: str, password: str) -> Callable[[date, list[str]], None]:
    """POST /api/v2/dags/restatement/dagRuns with a JWT from /auth/token (Airflow 3)."""
    import httpx

    def trigger(from_date: date, request_ids: list[str]) -> None:
        token = httpx.post(
            f"{api}/auth/token", json={"username": user, "password": password}, timeout=30
        ).json()["access_token"]
        response = httpx.post(
            f"{api}/api/v2/dags/restatement/dagRuns",
            headers={"Authorization": f"Bearer {token}"},
            json={
                "logical_date": None,
                "conf": {"from_date": from_date.isoformat(), "request_ids": request_ids},
            },
            timeout=30,
        )
        response.raise_for_status()
        print(f"restatement triggered from {from_date}: {response.json().get('dag_run_id')}")

    return trigger


def main() -> None:
    import io
    import json
    import os

    import fastavro
    import httpx
    from confluent_kafka import Consumer

    from spark_jobs.common.incidents import ops_dsn
    from spark_jobs.ops.restatement_requests import record_request
    from tessera_core.settings import Settings

    settings, dsn = Settings(), ops_dsn()
    trigger = airflow_trigger(
        os.environ.get("TESSERA_AIRFLOW_API", "http://localhost:8080"),
        os.environ.get("TESSERA_AIRFLOW_USER", "admin"),
        os.environ.get("TESSERA_AIRFLOW_PASSWORD", ""),
    )
    schemas: dict[int, Any] = {}  # writer schemas by registry id
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "group.id": GROUP,
            # A NEW group starts at the end: history replayed from the start would look "late"
            # (every record appended after its k(D)) and restate every closed date at once.
            "auto.offset.reset": "latest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([TOPIC])
    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        value = msg.value() or b""
        schema_id = int.from_bytes(value[1:5], "big")  # Confluent wire format
        if schema_id not in schemas:
            raw = httpx.get(f"{settings.schema_registry_url}/schemas/ids/{schema_id}", timeout=30)
            schemas[schema_id] = fastavro.parse_schema(json.loads(raw.json()["schema"]))
        event: Any = fastavro.schemaless_reader(io.BytesIO(value[5:]), schemas[schema_id])
        received_at = datetime.fromtimestamp(msg.timestamp()[1] / 1000, tz=UTC)
        handle(event, received_at, lambda t, v, d: record_request(dsn, t, v, d), trigger)
        consumer.commit(
            message=msg, asynchronous=False
        )  # after the request is safely in Postgres: at-least-once


if __name__ == "__main__":
    main()

"""ops.data_changes.v1: publish a data change, or consume them into cache invalidations
(P13 deep dive §5, step 10).

    python -m tessera_agents.cache.invalidation publish --type NAV_RESTATED --fund TSR-MASTER \
        --from 2026-03-16 [--to 2026-03-16] --source restatement/<run_id>
    python -m tessera_agents.cache.invalidation consume [--once]

The version bump is what makes a stale answer impossible; the event only has to arrive. A lost
event is still bounded by the 24-hour TTL, and the consumer commits after the bump (at-least-once:
a double bump only costs a few cache misses).
"""

import argparse
import io
import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import fastavro

TOPIC = "ops.data_changes.v1"
CHANGE_TYPES = ["NAV_RESTATED", "NAV_SIGNED_OFF", "LATE_TRADE", "BREAK_RESOLVED"]  # the enum
SCHEMA = fastavro.parse_schema(
    json.loads(
        (
            Path(__file__).resolve().parents[4]
            / "contracts"
            / "avro"
            / "ops"
            / "data_change.v1.avsc"
        ).read_text()
    )
)


def encode(record: dict[str, Any], schema_id: int) -> bytes:
    buffer = io.BytesIO()
    fastavro.schemaless_writer(buffer, SCHEMA, record)
    return b"\x00" + schema_id.to_bytes(4, "big") + buffer.getvalue()


def decode(payload: bytes) -> dict[str, Any]:
    return dict(fastavro.schemaless_reader(io.BytesIO(payload[5:]), SCHEMA, SCHEMA))  # type: ignore[arg-type]


def apply(redis: Any, change: dict[str, Any]) -> int:
    from tessera_agents.cache.semantic import invalidate

    return invalidate(redis, change["fund_id"], change["from_date"], change.get("to_date"))


def main() -> None:  # pragma: no cover (needs Kafka, the registry and Redis)
    import httpx
    import redis
    from confluent_kafka import Consumer, Producer

    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="cmd", required=True)
    pub = sub.add_parser("publish")
    pub.add_argument("--type", required=True, choices=CHANGE_TYPES)
    pub.add_argument("--fund", required=True)
    pub.add_argument("--from", dest="start", type=date.fromisoformat, required=True)
    pub.add_argument("--to", dest="end", type=date.fromisoformat)
    pub.add_argument("--source", required=True)
    con = sub.add_parser("consume")
    con.add_argument("--once", action="store_true")
    args = parser.parse_args()
    s = Settings()
    if args.cmd == "publish":
        schema_id = int(
            httpx.get(
                f"{s.schema_registry_url}/subjects/{TOPIC}-value/versions/latest", timeout=10
            ).json()["id"]
        )
        record = {
            "change_type": args.type,
            "fund_id": args.fund,
            "from_date": args.start,
            "to_date": args.end,
            "source": args.source,
            "event_time": datetime.now(UTC),
        }
        producer = Producer(
            {"bootstrap.servers": s.kafka_bootstrap, "acks": "all", "enable.idempotence": True}
        )
        producer.produce(TOPIC, key=args.fund.encode(), value=encode(record, schema_id))
        producer.flush(10)
        print(f"published {args.type} {args.fund} {args.start}..{args.end or 'onwards'}")
        return
    import os

    r = redis.Redis.from_url(os.environ.get("TESSERA_REDIS_URL", "redis://localhost:6379/0"))
    consumer = Consumer(
        {
            "bootstrap.servers": s.kafka_bootstrap,
            "group.id": "semantic-cache-invalidation",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([TOPIC])
    idle = 0
    while True:
        msg = consumer.poll(5)
        if msg is None or msg.error():
            idle += 1
            if args.once and idle >= 2:
                return
            continue
        idle, change = 0, decode(msg.value() or b"")
        dropped = apply(r, change)
        consumer.commit(message=msg, asynchronous=False)  # after the bump
        print(
            f"{change['change_type']} {change['fund_id']} {change['from_date']}.."
            f"{change.get('to_date') or 'onwards'}: {dropped} cached answers dropped",
            flush=True,
        )


if __name__ == "__main__":
    main()

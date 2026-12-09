"""The document event channel behind a two-method interface (P10 deep dive §2).

Locally: Kafka topic documents.object_created.v1 (Avro, Confluent wire format). In AWS: S3 event
-> SQS (+ DLQ), Phase 14; only the adapter changes. receive() hands out one event; ack() is
called only after the document reached a durable state, so a crash means redelivery, never loss.

SeaweedFS has no S3-style bucket notifications (its filer emits protobuf metadata events), so
the local writer publishes the event itself right after a successful PUT. The worker does not
trust the event: it re-reads the object and re-checks the content hash.
"""

import io
import json
from collections import deque
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

import fastavro

TOPIC = "documents.object_created.v1"
DLQ_TOPIC = "documents.object_created.dlq.v1"
SCHEMA = fastavro.parse_schema(
    json.loads(
        (
            Path(__file__).resolve().parents[4]
            / "contracts"
            / "avro"
            / "documents"
            / "object_created.v1.avsc"
        ).read_text()
    )
)


def event(
    stored: Any, size: int, content_type: str, channel: str, file_name: str
) -> dict[str, Any]:
    return {
        "document_id": stored.document_id,
        "bucket": stored.bucket,
        "key": stored.key,
        "size_bytes": size,
        "content_type": content_type,
        "channel": channel,
        "file_name": file_name,
        "event_time": datetime.now(UTC),
        "attempts": 0,
        "error": None,
    }


def encode(record: dict[str, Any], schema_id: int) -> bytes:
    buffer = io.BytesIO()
    fastavro.schemaless_writer(buffer, SCHEMA, record)
    return b"\x00" + schema_id.to_bytes(4, "big") + buffer.getvalue()


def decode(payload: bytes) -> dict[str, Any]:
    out: Any = fastavro.schemaless_reader(io.BytesIO(payload[5:]), SCHEMA, SCHEMA)
    return dict(out)


class DocumentQueue(Protocol):
    def publish(self, record: dict[str, Any], dead_letter: bool = False) -> None: ...
    def receive(self, timeout_s: float) -> dict[str, Any] | None: ...
    def ack(self) -> None: ...
    def nack(self) -> None: ...  # deliver the same event again


class MemoryQueue:
    def __init__(self) -> None:
        self.events: deque[dict[str, Any]] = deque()
        self.dead: list[dict[str, Any]] = []
        self.unacked: dict[str, Any] | None = None

    def publish(self, record: dict[str, Any], dead_letter: bool = False) -> None:
        (self.dead.append if dead_letter else self.events.append)(record)

    def receive(self, timeout_s: float) -> dict[str, Any] | None:
        if self.unacked is not None:  # not acked: delivered again (at-least-once)
            return self.unacked
        self.unacked = self.events.popleft() if self.events else None
        return self.unacked

    def ack(self) -> None:
        self.unacked = None

    def nack(self) -> None:
        return None  # unacked stays: receive() hands it out again


class KafkaQueue:  # pragma: no cover (live Kafka; exercised by the L3c live run)
    def __init__(self, group: str = "extraction-worker") -> None:
        import httpx
        from confluent_kafka import Consumer, Producer

        from tessera_core.settings import Settings

        s = Settings()
        self.schema_id = int(
            httpx.get(
                f"{s.schema_registry_url}/subjects/{TOPIC}-value/versions/latest", timeout=10
            ).json()["id"]
        )
        self.producer = Producer(
            {"bootstrap.servers": s.kafka_bootstrap, "acks": "all", "enable.idempotence": True}
        )
        self.consumer = Consumer(
            {
                "bootstrap.servers": s.kafka_bootstrap,
                "group.id": group,
                "enable.auto.commit": False,  # commit = ack, after the durable state
                "auto.offset.reset": "earliest",
            }
        )
        self.subscribed = False
        self.msg: Any = None

    def publish(self, record: dict[str, Any], dead_letter: bool = False) -> None:
        self.producer.produce(
            DLQ_TOPIC if dead_letter else TOPIC,
            key=record["document_id"].encode(),
            value=encode(record, self.schema_id),
        )
        self.producer.flush(10)

    def receive(self, timeout_s: float) -> dict[str, Any] | None:
        if not self.subscribed:
            self.consumer.subscribe([TOPIC])
            self.subscribed = True
        msg = self.consumer.poll(timeout_s)
        if msg is None or msg.error():
            return None
        self.msg = msg
        return decode(msg.value() or b"")

    def ack(self) -> None:
        if self.msg is not None:
            self.consumer.commit(message=self.msg, asynchronous=False)
            self.msg = None

    def nack(self) -> None:
        """Kafka has no per-message retry: rewind the partition to the failed offset."""
        from confluent_kafka import TopicPartition

        if self.msg is not None:
            m = self.msg
            self.consumer.seek(TopicPartition(m.topic(), m.partition(), m.offset()))
            self.msg = None

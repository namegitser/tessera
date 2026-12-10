"""Inference log producer: every prediction to ml.inference_log.v1 (P09 step 13; deep dive §8).

acks=all and idempotence (§4.2). produce() only appends to the client's buffer, microseconds on the
request path; poll(0) serves delivery callbacks without waiting. flush() runs on shutdown, or the
last seconds of predictions would be lost. Without Kafka settings the logger is a counted no-op,
so the server still serves (a missing audit trail is reported, not hidden).
"""

import io
import json
import math
import os
import socket
import struct
from pathlib import Path
from typing import Any

import fastavro
from prometheus_client import Counter

TOPIC = "ml.inference_log.v1"
SCHEMA_FILE = (
    Path(__file__).resolve().parents[3] / "contracts" / "avro" / "ml" / "inference_log.v1.avsc"
)
SCHEMA = fastavro.parse_schema(json.loads(SCHEMA_FILE.read_text()))
LOGGED = Counter("model_server_inference_logged_total", "records handed to the producer", ["role"])
NOT_LOGGED = Counter(
    "model_server_inference_not_logged_total", "records dropped: no Kafka configured"
)
POD = os.environ.get("HOSTNAME", socket.gethostname())


def encode(record: dict[str, Any], schema_id: int) -> bytes:
    """Confluent wire format: magic byte 0, big-endian schema id, schemaless Avro."""
    clean = record | {
        "features": {
            k: (None if v is None or math.isnan(v) else v) for k, v in record["features"].items()
        }
    }
    buffer = io.BytesIO()
    fastavro.schemaless_writer(buffer, SCHEMA, clean)
    return b"\x00" + struct.pack(">I", schema_id) + buffer.getvalue()


def decode(payload: bytes) -> dict[str, Any]:
    out: dict[str, Any] = fastavro.schemaless_reader(io.BytesIO(payload[5:]), SCHEMA, SCHEMA)
    return out


class InferenceLogger:
    def __init__(self, bootstrap: str | None, registry_url: str | None) -> None:
        self.producer: Any = None
        self.schema_id = 0
        if bootstrap and registry_url:
            import httpx
            from confluent_kafka import Producer

            self.schema_id = int(
                httpx.get(
                    f"{registry_url}/subjects/{TOPIC}-value/versions/latest", timeout=10
                ).json()["id"]
            )
            self.producer = Producer(
                {
                    "bootstrap.servers": bootstrap,
                    "acks": "all",
                    "enable.idempotence": True,
                    "linger.ms": 5,
                }
            )

    def log(self, record: dict[str, Any]) -> None:
        if self.producer is None:
            NOT_LOGGED.inc()
            return
        self.producer.produce(
            TOPIC, key=record["request_id"].encode(), value=encode(record, self.schema_id)
        )
        self.producer.poll(0)
        LOGGED.labels(record["role"]).inc()

    def flush(self, timeout_s: float = 10.0) -> int:
        """Remaining undelivered records after the wait (0 = everything delivered)."""
        return 0 if self.producer is None else int(self.producer.flush(timeout_s))

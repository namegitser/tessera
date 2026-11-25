"""Produce one Avro record to sandbox.hello.v1 (P00 step 10).

The serializer registers the schema on first use. That is fine locally; in shared
environments producers run with auto.register.schemas=false and CI registers schemas
after the compatibility check (Phase 02).
"""

from decimal import Decimal
from pathlib import Path

from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer

from tessera_core.settings import Settings

TOPIC = "sandbox.hello.v1"
SCHEMA = Path(__file__).parents[2] / "contracts/avro/sandbox/hello.v1.avsc"
RECORD = {"book_id": "TSR-USLS", "version": 1, "price": Decimal("112")}


def main() -> None:
    s = Settings()  # type: ignore[call-arg]  # required values come from .env
    registry = SchemaRegistryClient({"url": s.schema_registry_url})
    producer = SerializingProducer(
        {
            "bootstrap.servers": s.kafka_bootstrap,
            "key.serializer": StringSerializer("utf_8"),
            "value.serializer": AvroSerializer(registry, SCHEMA.read_text()),
            "acks": "all",
            "enable.idempotence": True,  # librdkafka defaults to false: set it explicitly
        }
    )
    producer.produce(TOPIC, key=RECORD["book_id"], value=RECORD)
    remaining = producer.flush(10)
    if remaining:
        raise SystemExit(f"{remaining} message(s) not delivered")
    print(f"produced to {TOPIC}: {RECORD}")


if __name__ == "__main__":
    main()

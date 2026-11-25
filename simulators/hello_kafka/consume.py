"""Read the latest record from sandbox.hello.v1 and check the Decimal survived exactly.

Uses a fresh consumer group each run and starts from the earliest offset, then reports the
last record it saw, so repeated runs stay deterministic.
"""

import uuid
from decimal import Decimal
from typing import Any

from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import StringDeserializer

from tessera_core.settings import Settings

TOPIC = "sandbox.hello.v1"
EXPECTED_PRICE = Decimal("112.0000000000")


def main() -> None:
    s = Settings()  # type: ignore[call-arg]
    registry = SchemaRegistryClient({"url": s.schema_registry_url})
    consumer = DeserializingConsumer(
        {
            "bootstrap.servers": s.kafka_bootstrap,
            "group.id": f"hello-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "key.deserializer": StringDeserializer("utf_8"),
            "value.deserializer": AvroDeserializer(registry),
        }
    )
    consumer.subscribe([TOPIC])
    last: dict[str, Any] | None = None
    try:
        while (msg := consumer.poll(5.0)) is not None:
            if msg.error():
                raise SystemExit(f"consume error: {msg.error()}")
            last = msg.value()
    finally:
        consumer.close()

    if last is None:
        raise SystemExit(f"no records on {TOPIC}")
    price = last["price"]
    print(f"consumed from {TOPIC}: {last}  (type of price: {type(price).__name__})")
    if not isinstance(price, Decimal) or price != EXPECTED_PRICE:
        raise SystemExit(f"price did not round-trip exactly: {price!r}")
    print(f"OK  price == Decimal('{EXPECTED_PRICE}')")


if __name__ == "__main__":
    main()

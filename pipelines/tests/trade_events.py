"""Trade events as the Phase 01 generator emits them, for the pipeline specs (a plain module:
conftest.py cannot be imported directly)."""

import io
import itertools
import json
import struct
from datetime import UTC, date, datetime
from decimal import Decimal

import fastavro
from pyspark.sql import DataFrame, SparkSession

from spark_jobs.ingest.kafka_trades_to_bronze import TOPIC, land_records, start_offsets
from tests_paths import REPO

AVSC = REPO / "contracts" / "avro" / "trading" / "trade_event.v1.avsc"
CURRENT = json.loads(AVSC.read_text())
# The same record before order_id existed: an "old writer" the registry still knows as id 1.
OLD = CURRENT | {"fields": [f for f in CURRENT["fields"] if f["name"] != "order_id"]}
SCHEMAS = {1: json.dumps(OLD), 2: json.dumps(CURRENT)}
STOCK_A = "00000000-0000-5000-8000-00000000000a"


def event(n: int = 1, **overrides: object) -> dict[str, object]:
    """A NEW BUY of Stock A in TSR-USLS on 2026-03-16; override any field."""
    base: dict[str, object] = {
        "event_id": f"00000000-0000-5000-8000-{n:012d}",
        "trade_id": f"TSR-USLS-20260316-{n:06d}",
        "event_type": "NEW",
        "version": 1,
        "fund_id": "TSR",
        "book_id": "TSR-USLS",
        "security_id": STOCK_A,
        "side": "BUY",
        "quantity": Decimal("1500.0000000000"),
        "price": Decimal("252.8200000000"),
        "trade_currency": "USD",
        "settle_currency": "USD",
        "trade_date": date(2026, 3, 16),
        "settle_date": date(2026, 3, 17),
        "commission": Decimal("7.5000000000"),
        "fees": Decimal("0.0100000000"),
        "counterparty_id": "BRK-01",
        "event_time": datetime(2026, 3, 16, 14, 30, tzinfo=UTC),
        "order_id": f"ORD-{n}",
    }
    return base | overrides


def wire(schema_id: int, record: dict[str, object]) -> bytes:
    """Confluent wire format: magic byte 0, 4-byte big-endian schema id, Avro binary."""
    buffer = io.BytesIO()
    writer = fastavro.parse_schema(json.loads(SCHEMAS[schema_id]))
    fastavro.schemaless_writer(buffer, writer, record)
    return b"\x00" + struct.pack(">I", schema_id) + buffer.getvalue()


def kafka_frame(spark: SparkSession, records: list[tuple[int, int, bytes, datetime]]) -> DataFrame:
    """(partition, offset, value, timestamp) -> a frame shaped like spark.read.format("kafka")."""
    rows = [(b"TSR-USLS", v, TOPIC, p, o, ts, 1) for p, o, v, ts in records]
    schema = (
        "key binary, value binary, topic string, partition int, offset long, "
        "timestamp timestamp, timestampType int"
    )
    return spark.createDataFrame(rows, schema)


class Topic:
    """A one-partition topic for specs: append events with their broker timestamps, then sink
    them to bronze through the real step-9 code."""

    def __init__(self, spark: SparkSession) -> None:
        self.spark = spark
        # Continue after what bronze holds: the sink keeps only the first record per offset, so
        # restarting at 0 would silently drop events (several topics in one test, Hypothesis).
        self.offset = max(start_offsets(spark, [0])[0], 0)  # -2 (never read) -> 0
        self.pending: list[tuple[int, int, bytes, datetime]] = []

    def send(self, record: dict[str, object], at: datetime) -> None:
        self.pending.append((0, self.offset, wire(2, record), at))
        self.offset += 1

    def send_raw(self, value: bytes, at: datetime) -> None:
        self.pending.append((0, self.offset, value, at))
        self.offset += 1

    def sink(self) -> None:
        land_records(self.spark, kafka_frame(self.spark, self.pending), SCHEMAS)
        self.pending = []


# ---- the phase doc's worked example (P02 "Domain concepts") ----------------------------------

DAY1 = date(2026, 3, 16)


def at(day: int, hour: int, minute: int) -> datetime:
    return datetime(2026, 3, day, hour, minute, tzinfo=UTC)


def securities(spark: SparkSession) -> None:
    """Stock A in the SCD2 table, a USD security valid since January."""
    row = (STOCK_A, "STKA", "XNAS", "US0000000001", None, None, "STOCK A INC", "USD", "Equity",
           None, "US", "ACTIVE", "hash", date(2026, 1, 1), None, True)  # fmt: skip
    table = "tessera.reference.securities"
    spark.createDataFrame([row], spark.table(table).schema).writeTo(table).append()


_ids = itertools.count(1)


def trade(
    trade_id: str, version: int, event_type: str, quantity: str, **kw: object
) -> dict[str, object]:
    """One event of `trade_id`; event ids are unique per call, like the generator's."""
    fields: dict[str, object] = {
        "trade_id": trade_id,
        "version": version,
        "event_type": event_type,
        "quantity": Decimal(quantity),
    }
    return event(next(_ids), **(fields | kw))


def worked_example(topic: Topic) -> None:
    """The phase doc's four trades in Stock A, book TSR-USLS, sent in knowledge-time order."""
    topic.send(trade("TR-0001", 1, "NEW", "1000", trade_date=date(2026, 3, 2),
                     settle_date=date(2026, 3, 3)), at(2, 15, 0))  # fmt: skip
    topic.send(trade("TR-0100", 1, "NEW", "250"), at(16, 14, 2))
    topic.send(trade("TR-0101", 1, "NEW", "50"), at(16, 15, 5))
    topic.send(trade("TR-0101", 2, "CANCEL", "50"), at(16, 15, 40))
    topic.send(trade("TR-0100", 2, "AMEND", "200"), at(16, 16, 45))
    topic.send(trade("TR-0102", 1, "NEW", "100"), at(17, 12, 30))  # the late trade

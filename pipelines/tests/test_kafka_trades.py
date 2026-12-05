"""Spec for the Kafka trades -> bronze batch sink (P02 step 9; phase doc §5). Written first.

The specs feed `land_records` a DataFrame shaped exactly like Spark's Kafka source (key, value,
topic, partition, offset, timestamp, timestampType), so they need no broker. The real topic is
checked on the stack (session log, "How to verify").
"""

import io
import json
import struct
from datetime import UTC, date, datetime
from decimal import Decimal

import fastavro
import yaml
from pyspark.sql import DataFrame, SparkSession

from spark_jobs.ingest.kafka_trades_to_bronze import (
    TABLE,
    TOPIC,
    decode_wire,
    land_records,
    start_offsets,
)
from tests_paths import REPO, TABLES

AVSC = REPO / "contracts" / "avro" / "trading" / "trade_event.v1.avsc"
CURRENT = json.loads(AVSC.read_text())
# The same record before order_id existed: an "old writer" the registry still knows as id 1.
OLD = CURRENT | {"fields": [f for f in CURRENT["fields"] if f["name"] != "order_id"]}
SCHEMAS = {1: json.dumps(OLD), 2: json.dumps(CURRENT)}
LATE_EVENING_UTC = datetime(2026, 3, 16, 20, 0, tzinfo=UTC)  # already 17 March in India


def _event(n: int) -> dict[str, object]:
    return {
        "event_id": f"00000000-0000-5000-8000-{n:012d}",
        "trade_id": f"TSR-USLS-20260316-{n:06d}",
        "event_type": "NEW",
        "version": 1,
        "fund_id": "TSR",
        "book_id": "TSR-USLS",
        "security_id": "00000000-0000-5000-8000-0000000000a1",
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


def _wire(schema_id: int, event: dict[str, object]) -> bytes:
    """Confluent wire format: magic byte 0, 4-byte big-endian schema id, Avro binary."""
    buffer = io.BytesIO()
    writer = fastavro.parse_schema(json.loads(SCHEMAS[schema_id]))
    fastavro.schemaless_writer(buffer, writer, event)
    return b"\x00" + struct.pack(">I", schema_id) + buffer.getvalue()


def _kafka(spark: SparkSession, records: list[tuple[int, int, bytes]]) -> DataFrame:
    """(partition, offset, value) -> a frame shaped like spark.read.format("kafka")."""
    rows = [(b"TSR-USLS", v, TOPIC, p, o, LATE_EVENING_UTC, 1) for p, o, v in records]
    schema = (
        "key binary, value binary, topic string, partition int, offset long, "
        "timestamp timestamp, timestampType int"
    )
    return spark.createDataFrame(rows, schema)


# ---- the wire format and Avro schema resolution (pure Python) -----------------------------------


def test_decode_reads_current_writer_exactly() -> None:
    schema_id, fields, error = decode_wire(_wire(2, _event(7)), SCHEMAS)

    assert (schema_id, error) == (2, None)
    assert fields["quantity"] == "1500.0000000000"  # exact decimal text, never a float
    assert fields["trade_date"] == "2026-03-16"
    assert fields["event_time"] == "2026-03-16T14:30:00+00:00"
    assert fields["side"] == "BUY" and fields["version"] == "1"
    assert fields["order_id"] == "ORD-7"


def test_old_writer_is_resolved_to_the_contract() -> None:
    event = _event(7)
    del event["order_id"]

    schema_id, fields, error = decode_wire(_wire(1, event), SCHEMAS)

    assert (schema_id, error) == (1, None)
    assert fields["order_id"] is None  # reader default from the contract
    assert fields["trade_id"] == "TSR-USLS-20260316-000007"


def test_not_wire_format_is_an_error_not_a_crash() -> None:
    schema_id, fields, error = decode_wire(b'{"json": "not avro"}', SCHEMAS)

    assert schema_id is None and fields == {}
    assert error is not None and "magic byte" in error


def test_unknown_schema_id_is_an_error() -> None:
    raw = b"\x00" + struct.pack(">I", 99) + b"\x02"

    schema_id, fields, error = decode_wire(raw, SCHEMAS)

    assert schema_id == 99 and fields == {}
    assert error is not None and "99" in error


def test_bronze_contract_lists_every_avro_field_in_order() -> None:
    contract = yaml.safe_load((TABLES / "bronze.trades_raw.yaml").read_text())
    columns = [c["name"] for c in contract["columns"]]

    assert columns[-len(CURRENT["fields"]) :] == [f["name"] for f in CURRENT["fields"]]


# ---- landing into bronze (Spark) ----------------------------------------------------------------


def test_one_row_per_offset_however_often_it_runs(spark: SparkSession, tables: list[str]) -> None:
    batch = _kafka(spark, [(0, n, _wire(2, _event(n))) for n in range(5)])

    first = land_records(spark, batch, SCHEMAS)
    again = land_records(spark, batch, SCHEMAS)

    counts = spark.sql(
        f"SELECT count(*) AS n, count(DISTINCT kafka_partition, kafka_offset) AS d FROM {TABLE}"
    ).collect()[0]
    assert (first, again) == (5, 0)
    assert (counts.n, counts.d) == (5, 5)


def test_a_business_duplicate_at_a_new_offset_is_kept(
    spark: SparkSession, tables: list[str]
) -> None:
    same = _wire(2, _event(1))  # the simulator's 0.1% duplicates: same event_id, new offset

    land_records(spark, _kafka(spark, [(0, 0, same), (0, 1, same)]), SCHEMAS)

    assert spark.table(TABLE).where("event_id IS NOT NULL").count() == 2  # conform dedupes, not us


def test_undecodable_record_is_kept_with_its_bytes(spark: SparkSession, tables: list[str]) -> None:
    junk = b"\x07garbage"

    land_records(spark, _kafka(spark, [(3, 0, junk)]), SCHEMAS)

    row = spark.table(TABLE).collect()[0]
    assert bytes(row._raw_value) == junk and row.decode_error is not None
    assert row.event_id is None and row._schema_id is None
    assert row._business_date == date(2026, 3, 16)  # falls back to the UTC date it arrived


def test_knowledge_time_is_kafkas_timestamp(spark: SparkSession, tables: list[str]) -> None:
    land_records(spark, _kafka(spark, [(0, 0, _wire(2, _event(1)))]), SCHEMAS)

    row = spark.table(TABLE).collect()[0]
    # Compared as Spark renders it (session zone UTC): collect() would give a naive datetime in
    # the Python process's local zone, which tests the laptop, not the job.
    received = spark.sql(f"SELECT CAST(_received_at AS STRING) AS t FROM {TABLE}").collect()[0].t
    assert received == "2026-03-16 20:00:00"  # Kafka's timestamp, not this job's clock
    assert row.kafka_timestamp_type == "LogAppendTime"
    assert row._ingest_date == date(2026, 3, 16)  # UTC date, though it is 17 March in India
    assert row._business_date == date(2026, 3, 16)  # the trade date
    assert row._source == TOPIC and row._file_name == f"{TOPIC}/0/0"
    assert row.kafka_key == "TSR-USLS"


def test_start_offsets_continue_from_the_table(spark: SparkSession, tables: list[str]) -> None:
    records = [(0, n, _wire(2, _event(n))) for n in range(3)]
    records += [(4, n, _wire(2, _event(10 + n))) for n in range(2)]
    land_records(spark, _kafka(spark, records), SCHEMAS)

    offsets = start_offsets(spark, [0, 1, 2, 3, 4, 5])

    assert offsets == {0: 3, 1: -2, 2: -2, 3: -2, 4: 2, 5: -2}  # -2 = earliest (never read)

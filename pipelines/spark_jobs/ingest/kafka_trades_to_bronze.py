"""Kafka trades -> bronze.trades_raw, a batch sink run on demand (P02 step 9; phase doc §5).

    make kafka-trades        # reads every new offset since the last run, then stops

1. Start offsets per partition = max(kafka_offset) + 1 read from bronze.trades_raw itself, so
   "rows written" and "progress recorded" are one atomic Iceberg commit (no separate offset store
   that could disagree with the table). End offsets = each partition's high watermark, captured
   once at job start: records produced while the job runs wait for the next run.
2. Records use the Confluent wire format (byte 0 = magic 0, bytes 1-4 = big-endian schema id,
   then Avro). Each value is decoded with ITS writer schema from Schema Registry and the repo
   contract as the reader schema (Avro schema resolution: an old record reads order_id = null).
3. Insert-only MERGE on (topic, partition, offset): a repeated or concurrent run adds nothing.
   A record that cannot be decoded is still stored, with its exact bytes and decode_error:
   bronze keeps what arrived. Business duplicates (same event_id, new offset) are kept too;
   conform_trades removes them (P02 session 3).
"""

import io
import json
from datetime import UTC, date, datetime
from decimal import Decimal
from functools import lru_cache
from pathlib import Path
from typing import Any, cast

import fastavro
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as func
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

TOPIC = "trading.trade_events.v1"
TABLE = "tessera.bronze.trades_raw"
SCHEMA_VERSION = 1  # the topic's major version (.v1)
EARLIEST = -2  # Spark's code for "from the first offset still in the topic"
TIMESTAMP_TYPES = {0: "CreateTime", 1: "LogAppendTime"}  # Spark's timestampType column

CONTRACT = Path(__file__).resolve().parents[3] / "contracts/avro/trading/trade_event.v1.avsc"
READER: dict[str, Any] = json.loads(CONTRACT.read_text(encoding="utf-8"))
FIELDS = [f["name"] for f in READER["fields"]]
DECODED = StructType(
    [StructField("_schema_id", IntegerType()), StructField("decode_error", StringType())]
    + [StructField(f, StringType()) for f in FIELDS]  # bronze stores strings
)


# ---- decoding (pure Python, runs inside the Spark Python workers) -------------------------------


@lru_cache(maxsize=32)
def _parsed(schema_json: str) -> Any:
    """fastavro's compiled form of a schema; parsed once per worker, not once per record."""
    return fastavro.parse_schema(json.loads(schema_json))


def _text(value: object) -> str | None:
    """A decoded Avro value as bronze text. Decimals keep their exact digits (no float ever)."""
    if value is None:
        return None
    if isinstance(value, Decimal):
        return format(value, "f")  # "1500.0000000000", never "1.5E+3"
    if isinstance(value, datetime):  # check before date: a datetime is also a date
        return value.astimezone(UTC).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return str(value)  # strings, ints, UUIDs, enum symbols


def decode_wire(
    value: bytes, writer_schemas: dict[int, str]
) -> tuple[int | None, dict[str, str | None], str | None]:
    """(schema_id, fields as text, error) for one Confluent wire-format record. Never raises:
    a bad record becomes an error string, so one poison message cannot stop the sink."""
    if len(value) < 5 or value[0] != 0:
        return None, {}, "not Confluent wire format: magic byte is not 0 (or under 5 bytes)"
    schema_id = int.from_bytes(value[1:5], "big")
    if schema_id not in writer_schemas:
        return schema_id, {}, f"schema id {schema_id} is not in Schema Registry"
    try:
        decoded = fastavro.schemaless_reader(
            io.BytesIO(value[5:]),
            _parsed(writer_schemas[schema_id]),  # how the producer wrote it
            _parsed(json.dumps(READER)),  # how we read it: the repo contract
        )
    except Exception as e:  # noqa: BLE001 (any malformed bytes: keep the row, record why)
        return schema_id, {}, f"avro decode failed: {e!r}"
    record = cast(dict[str, Any], decoded)  # a record schema always decodes to a dict
    return schema_id, {f: _text(record.get(f)) for f in FIELDS}, None


def _decoder(writer_schemas: dict[int, str]) -> Any:
    """A Spark UDF value -> struct of decoded columns. Only `value` goes through Python; the
    Kafka offsets and timestamp stay native Spark columns. A plain (row-at-a-time) UDF, not a
    pandas UDF: the work per record is Python (fastavro) either way, and PySpark 3.5's pandas
    path imports distutils, which Python 3.12 removed."""

    def decode(raw: bytes) -> tuple[object, ...]:
        schema_id, fields, error = decode_wire(bytes(raw), writer_schemas)
        return (schema_id, error, *(fields.get(f) for f in FIELDS))

    return func.udf(decode, DECODED)


# ---- bronze -------------------------------------------------------------------------------------


def start_offsets(spark: SparkSession, partitions: list[int]) -> dict[int, int]:
    """Next offset to read per partition, from the table itself; EARLIEST if never read."""
    seen = {
        r.kafka_partition: r.next_offset
        for r in spark.table(TABLE)
        .where(func.col("kafka_topic") == TOPIC)
        .groupBy("kafka_partition")
        .agg((func.max("kafka_offset") + 1).alias("next_offset"))
        .collect()
    }
    return {p: seen.get(p, EARLIEST) for p in partitions}


def land_records(spark: SparkSession, records: DataFrame, writer_schemas: dict[int, str]) -> int:
    """Decode a Kafka-source frame and insert-only MERGE it into bronze; returns rows added."""
    coordinates = [func.col("topic"), func.col("partition"), func.col("offset")]
    received = func.col("timestamp")  # the Kafka record timestamp: LogAppendTime on this topic
    timestamp_type: Column = func.lit(None)
    for code, name in TIMESTAMP_TYPES.items():
        timestamp_type = func.when(func.col("timestampType") == code, name).otherwise(
            timestamp_type
        )
    staged = records.withColumn("d", _decoder(writer_schemas)(func.col("value"))).select(
        func.sha2(func.concat_ws("|", *coordinates), 256).alias("_ingest_id"),
        func.col("topic").alias("_source"),
        func.concat_ws("/", *coordinates).alias("_file_name"),
        received.alias("_received_at"),
        # The trade date when decodable, else the UTC date it arrived (session zone is UTC).
        func.coalesce(func.to_date("d.trade_date"), func.to_date(received)).alias("_business_date"),
        func.lit(SCHEMA_VERSION).alias("_schema_version"),
        func.to_date(received).alias("_ingest_date"),
        func.col("topic").alias("kafka_topic"),
        func.col("partition").alias("kafka_partition"),
        func.col("offset").alias("kafka_offset"),
        func.col("key").cast("string").alias("kafka_key"),
        received.alias("kafka_timestamp"),
        timestamp_type.alias("kafka_timestamp_type"),
        func.col("value").alias("_raw_value"),
        "d.*",
    )
    staged.createOrReplaceTempView("staged_trades")
    before = spark.table(TABLE).count()
    spark.sql(f"""
        MERGE INTO {TABLE} t
        USING staged_trades s
        ON t.kafka_topic = s.kafka_topic AND t.kafka_partition = s.kafka_partition
           AND t.kafka_offset = s.kafka_offset
        WHEN NOT MATCHED THEN INSERT *
    """)
    return spark.table(TABLE).count() - before


# ---- Kafka and Schema Registry (the thin, I/O half; checked on the stack) -----------------------


def kafka_bounds(bootstrap: str) -> dict[int, int]:
    """{partition: high watermark} at this moment: the job's end offsets."""
    from confluent_kafka import Consumer, TopicPartition

    # A consumer only to ask the broker; it never subscribes or commits, so group.id is inert.
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "tessera-trades-sink-probe"})
    try:
        topic = consumer.list_topics(TOPIC, timeout=10).topics[TOPIC]
        if topic.error is not None:
            raise RuntimeError(f"{TOPIC}: {topic.error}")
        return {
            p: consumer.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=10)[1]
            for p in sorted(topic.partitions)
        }
    finally:
        consumer.close()


def read_kafka(
    spark: SparkSession, bootstrap: str, start: dict[int, int], end: dict[int, int]
) -> DataFrame:
    """Spark's batch Kafka source over exact offset ranges (every partition must be listed)."""

    def offsets(by_partition: dict[int, int]) -> str:
        return json.dumps({TOPIC: {str(p): o for p, o in by_partition.items()}})

    return (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", TOPIC)
        .option("startingOffsets", offsets(start))
        .option("endingOffsets", offsets(end))
        .load()  # failOnDataLoss stays true: if retention deleted unread offsets, fail loudly
    )


def writer_schemas(records: DataFrame, registry_url: str) -> dict[int, str]:
    """The writer schema for every schema id in this batch, from Schema Registry."""
    import httpx

    ids = [
        r.schema_id
        for r in records.where(func.substring("value", 1, 1) == func.unhex(func.lit("00")))
        .select(func.conv(func.hex(func.substring("value", 2, 4)), 16, 10).alias("schema_id"))
        .distinct()
        .collect()
    ]
    schemas = {}
    for schema_id in map(int, ids):
        # 60 s: a cold registry answered its first id lookup in 21 s on the laptop (S12).
        response = httpx.get(f"{registry_url}/schemas/ids/{schema_id}", timeout=60)
        if response.status_code == 404:  # unknown id: those records land with decode_error
            continue
        response.raise_for_status()
        schemas[schema_id] = response.json()["schema"]
    return schemas


def main() -> None:
    import uuid

    from spark_jobs.common.spark_session import build_session
    from spark_jobs.ingest.load_bronze import _record_run
    from tessera_core.settings import Settings

    settings = Settings()
    spark = build_session(settings, "kafka_trades_to_bronze", extra_packages=(SPARK_KAFKA,))
    spark.sparkContext.setLogLevel("WARN")
    run_id, started = str(uuid.uuid4()), datetime.now(UTC)

    end = kafka_bounds(settings.kafka_bootstrap)
    start = start_offsets(spark, sorted(end))
    records = read_kafka(spark, settings.kafka_bootstrap, start, end)
    added = land_records(spark, records, writer_schemas(records, settings.schema_registry_url))
    # job_runs needs a business date; a sink is not per date, so it records the UTC run date.
    _record_run(spark, run_id, "kafka_trades_to_bronze", started.date(), started, "SUCCESS")
    print(f"{TOPIC}: start={start} end={end} rows added={added}")


# Same Spark (3.5.9) and Scala (2.12) as pyspark and the Iceberg runtime.
SPARK_KAFKA = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9"

if __name__ == "__main__":
    # Run main() from the module imported by its real name, not from __main__: Spark pickles
    # the UDF's helpers by module name, and a worker cannot import "__main__._parsed".
    from spark_jobs.ingest import kafka_trades_to_bronze

    kafka_trades_to_bronze.main()

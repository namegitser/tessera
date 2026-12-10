"""Kafka topic -> bronze table, a batch sink run on demand (P02 step 9; generalised in P09).

One `Sink` per topic: the repo Avro contract is the reader schema, every field lands as text, and
the Kafka coordinates make each record land exactly once (insert-only MERGE on topic, partition,
offset). Start offsets come from the table itself, so rows written and progress recorded are one
atomic Iceberg commit. A record that cannot be decoded is still stored with its bytes and
decode_error: bronze keeps what arrived. Business duplicates are kept; consumers de-duplicate.
"""

import io
import json
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from functools import lru_cache
from pathlib import Path
from typing import Any, cast

import fastavro
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as func
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

EARLIEST = -2  # Spark's code for "from the first offset still in the topic"
TIMESTAMP_TYPES = {0: "CreateTime", 1: "LogAppendTime"}
REPO = Path(__file__).resolve().parents[3]


@dataclass(frozen=True)
class Sink:
    topic: str
    table: str
    contract: str  # repo-relative path of the topic's Avro schema (the reader schema)
    schema_version: int  # the topic's major version
    business_date_field: str  # decoded field whose date is _business_date (else the arrival date)

    @property
    def reader(self) -> dict[str, Any]:
        return cast(dict[str, Any], json.loads((REPO / self.contract).read_text(encoding="utf-8")))

    @property
    def fields(self) -> list[str]:
        return [f["name"] for f in self.reader["fields"]]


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
    if isinstance(value, dict | list):
        return json.dumps(value, sort_keys=True, default=str)  # maps and arrays as JSON text
    return str(value)  # strings, ints, UUIDs, enum symbols


def decode_wire(
    value: bytes, writer_schemas: dict[int, str], reader_json: str, fields: tuple[str, ...]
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
            io.BytesIO(value[5:]), _parsed(writer_schemas[schema_id]), _parsed(reader_json)
        )
    except Exception as e:  # noqa: BLE001 (any malformed bytes: keep the row, record why)
        return schema_id, {}, f"avro decode failed: {e!r}"
    record = cast(dict[str, Any], decoded)
    return schema_id, {f: _text(record.get(f)) for f in fields}, None


def _decoder(sink: Sink, writer_schemas: dict[int, str]) -> Any:
    """A Spark UDF value -> struct of decoded columns (plain UDF: PySpark 3.5's pandas path imports
    distutils, which Python 3.12 removed). Only plain data is captured, so workers can unpickle
    it."""
    reader_json, fields = json.dumps(sink.reader), tuple(sink.fields)
    struct = StructType(
        [StructField("_schema_id", IntegerType()), StructField("decode_error", StringType())]
        + [StructField(f, StringType()) for f in fields]
    )

    def decode(raw: bytes) -> tuple[object, ...]:
        schema_id, values, error = decode_wire(bytes(raw), writer_schemas, reader_json, fields)
        return (schema_id, error, *(values.get(f) for f in fields))

    return func.udf(decode, struct)


def start_offsets(spark: SparkSession, sink: Sink, partitions: list[int]) -> dict[int, int]:
    """Next offset to read per partition, from the table itself; EARLIEST if never read."""
    seen = {
        r.kafka_partition: r.next_offset
        for r in spark.table(sink.table)
        .where(func.col("kafka_topic") == sink.topic)
        .groupBy("kafka_partition")
        .agg((func.max("kafka_offset") + 1).alias("next_offset"))
        .collect()
    }
    return {p: seen.get(p, EARLIEST) for p in partitions}


def land_records(
    spark: SparkSession, sink: Sink, records: DataFrame, writer_schemas: dict[int, str]
) -> int:
    """Decode a Kafka-source frame and insert-only MERGE it into bronze; returns rows added."""
    coordinates = [func.col("topic"), func.col("partition"), func.col("offset")]
    received = func.col("timestamp")  # the Kafka record timestamp
    timestamp_type: Column = func.lit(None)
    for code, name in TIMESTAMP_TYPES.items():
        timestamp_type = func.when(func.col("timestampType") == code, name).otherwise(
            timestamp_type
        )
    staged = records.withColumn("d", _decoder(sink, writer_schemas)(func.col("value"))).select(
        func.sha2(func.concat_ws("|", *coordinates), 256).alias("_ingest_id"),
        func.col("topic").alias("_source"),
        func.concat_ws("/", *coordinates).alias("_file_name"),
        received.alias("_received_at"),
        func.coalesce(func.to_date(f"d.{sink.business_date_field}"), func.to_date(received)).alias(
            "_business_date"
        ),
        func.lit(sink.schema_version).alias("_schema_version"),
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
    view = "staged_" + sink.topic.replace(".", "_")
    staged.createOrReplaceTempView(view)
    before = spark.table(sink.table).count()
    spark.sql(f"""
        MERGE INTO {sink.table} t
        USING {view} s
        ON t.kafka_topic = s.kafka_topic AND t.kafka_partition = s.kafka_partition
           AND t.kafka_offset = s.kafka_offset
        WHEN NOT MATCHED THEN INSERT *
    """)
    return spark.table(sink.table).count() - before


def kafka_bounds(bootstrap: str, topic: str) -> dict[int, int]:
    """{partition: high watermark} at this moment: the job's end offsets."""
    from confluent_kafka import Consumer, TopicPartition

    # A consumer only to ask the broker; it never subscribes or commits, so group.id is inert.
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "tessera-bronze-sink-probe"})
    try:
        meta = consumer.list_topics(topic, timeout=10).topics[topic]
        if meta.error is not None:
            raise RuntimeError(f"{topic}: {meta.error}")
        return {
            p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1]
            for p in sorted(meta.partitions)
        }
    finally:
        consumer.close()


def read_kafka(
    spark: SparkSession, bootstrap: str, topic: str, start: dict[int, int], end: dict[int, int]
) -> DataFrame:
    """Spark's batch Kafka source over exact offset ranges (every partition must be listed)."""

    def offsets(by_partition: dict[int, int]) -> str:
        return json.dumps({topic: {str(p): o for p, o in by_partition.items()}})

    return (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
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


def run(sink: Sink, job_name: str) -> None:  # pragma: no cover (needs the live stack)
    import uuid

    from spark_jobs.common.spark_session import build_session
    from spark_jobs.ingest.load_bronze import _record_run
    from tessera_core.settings import Settings

    settings = Settings()
    spark = build_session(settings, job_name, extra_packages=(SPARK_KAFKA,))
    spark.sparkContext.setLogLevel("WARN")
    run_id, started = str(uuid.uuid4()), datetime.now(UTC)
    end = kafka_bounds(settings.kafka_bootstrap, sink.topic)
    start = start_offsets(spark, sink, sorted(end))
    records = read_kafka(spark, settings.kafka_bootstrap, sink.topic, start, end)
    added = land_records(
        spark, sink, records, writer_schemas(records, settings.schema_registry_url)
    )
    # job_runs needs a business date; a sink is not per date, so it records the UTC run date.
    _record_run(spark, run_id, job_name, started.date(), started, "SUCCESS")
    print(f"{sink.topic}: start={start} end={end} rows added={added}")


# Same Spark (3.5.9) and Scala (2.12) as pyspark and the Iceberg runtime.
SPARK_KAFKA = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9"

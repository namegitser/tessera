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

import json
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from spark_jobs.ingest import kafka_to_bronze as sink_lib
from spark_jobs.ingest.kafka_to_bronze import EARLIEST, SPARK_KAFKA, Sink, writer_schemas

__all__ = [
    "EARLIEST",
    "FIELDS",
    "SPARK_KAFKA",
    "TABLE",
    "TOPIC",
    "decode_wire",
    "land_records",
    "start_offsets",
    "writer_schemas",
]

TRADES = Sink(
    topic="trading.trade_events.v1",
    table="tessera.bronze.trades_raw",
    contract="contracts/avro/trading/trade_event.v1.avsc",
    schema_version=1,
    business_date_field="trade_date",  # the trade date when decodable, else the arrival date
)
TOPIC, TABLE, FIELDS = TRADES.topic, TRADES.table, TRADES.fields
READER: dict[str, Any] = TRADES.reader


def decode_wire(
    value: bytes, writer_schemas: dict[int, str]
) -> tuple[int | None, dict[str, str | None], str | None]:
    return sink_lib.decode_wire(value, writer_schemas, json.dumps(READER), tuple(FIELDS))


def start_offsets(spark: SparkSession, partitions: list[int]) -> dict[int, int]:
    return sink_lib.start_offsets(spark, TRADES, partitions)


def land_records(spark: SparkSession, records: DataFrame, writer_schemas: dict[int, str]) -> int:
    return sink_lib.land_records(spark, TRADES, records, writer_schemas)


def main() -> None:  # pragma: no cover (needs the live stack)
    sink_lib.run(TRADES, "kafka_trades_to_bronze")


if __name__ == "__main__":
    main()

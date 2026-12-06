"""Kafka ml.inference_log.v1 -> bronze.inference_log (P09 step 13; deep dive §8).

    make inference-log-sink        # every new offset since the last run, then stops

Append-only like all bronze: a caller retry with the same request_id is a second record and stays
a second row; reports de-duplicate on (request_id, role). Same sink as the trades topic.
"""

from spark_jobs.ingest import kafka_to_bronze as sink_lib
from spark_jobs.ingest.kafka_to_bronze import Sink

INFERENCE_LOG = Sink(
    topic="ml.inference_log.v1",
    table="tessera.bronze.inference_log",
    contract="contracts/avro/ml/inference_log.v1.avsc",
    schema_version=1,
    business_date_field="event_time",
)

if __name__ == "__main__":
    sink_lib.run(INFERENCE_LOG, "inference_log_to_bronze")

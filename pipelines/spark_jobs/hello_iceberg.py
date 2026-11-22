"""Iceberg hello world: append one row to tessera.bronze.smoke_test and read it back exactly.

Proves the local lakehouse works end to end: Spark (JDK 17) -> Iceberg REST catalog
(pointers in Postgres) -> Parquet files in SeaweedFS (S3 API). Each run appends one row,
so the snapshot count grows by one per run; the table doubles as a canary.

Run: make hello-iceberg
"""

import uuid
from datetime import UTC, date, datetime
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from tessera_core.bronze import ingest_date
from tessera_core.settings import Settings

TABLE = "tessera.bronze.smoke_test"
AMOUNT = Decimal("22420.00")  # Domain Doc Day 1: 200 x 112.00 + 20.00 commission

SCHEMA = StructType(
    [
        StructField("_ingest_id", StringType(), False),
        StructField("_source", StringType(), False),
        StructField("_file_name", StringType(), True),
        StructField("_received_at", TimestampType(), False),
        StructField("_business_date", DateType(), False),
        StructField("_schema_version", IntegerType(), False),
        StructField("_ingest_date", DateType(), False),
        StructField("amount", DecimalType(38, 10), False),
        StructField("currency", StringType(), False),
    ]
)


def build_spark(s: Settings) -> SparkSession:
    cat = "spark.sql.catalog.tessera"
    return (
        SparkSession.builder.appName("hello_iceberg")
        .master("local[2]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")  # progress bars garble the summary line
        .config("spark.jars.packages", s.spark_iceberg_packages)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(cat, "org.apache.iceberg.spark.SparkCatalog")
        .config(f"{cat}.type", "rest")
        .config(f"{cat}.uri", s.iceberg_rest_uri)
        .config(f"{cat}.warehouse", "s3://warehouse/")
        .config(f"{cat}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"{cat}.s3.endpoint", s.s3_endpoint)
        .config(f"{cat}.s3.path-style-access", "true")
        .config(f"{cat}.s3.access-key-id", s.s3_access_key.get_secret_value())
        .config(f"{cat}.s3.secret-access-key", s.s3_secret_key.get_secret_value())
        .config(f"{cat}.client.region", s.s3_region)
        .getOrCreate()
    )


def main() -> None:
    s = Settings()  # type: ignore[call-arg]  # required values come from .env / environment
    spark = build_spark(s)
    spark.sparkContext.setLogLevel("WARN")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS tessera.bronze")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {TABLE} (
          _ingest_id STRING, _source STRING, _file_name STRING, _received_at TIMESTAMP,
          _business_date DATE, _schema_version INT, _ingest_date DATE,
          amount DECIMAL(38,10), currency STRING)
        USING iceberg
        PARTITIONED BY (_source, _ingest_date)
        TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd')
    """)

    now = datetime.now(UTC)
    ingest_id = str(uuid.uuid4())
    row = (ingest_id, "smoke", None, now, date(2026, 3, 16), 1, ingest_date(now), AMOUNT, "USD")
    spark.createDataFrame([row], SCHEMA).writeTo(TABLE).append()

    table = spark.table(TABLE)
    back = table.where(table["_ingest_id"] == ingest_id).select("amount", "currency").collect()
    if len(back) != 1 or back[0]["amount"] != AMOUNT:
        raise SystemExit(f"round trip failed: {back}")

    rows = table.count()
    # Iceberg metadata tables: every snapshot (one per commit) and every live data file.
    snaps = spark.table(f"{TABLE}.snapshots").orderBy("committed_at").collect()
    path = spark.table(f"{TABLE}.files").select("file_path").first()[0]  # type: ignore[index]
    print(f"OK  amount={back[0]['amount']}  rows={rows}  snapshots={len(snaps)}")
    print(f"    last operation={snaps[-1]['operation']}  example file={path}")
    spark.stop()


if __name__ == "__main__":
    main()

"""Spark sessions for Tessera jobs and tests (P02; catalog name `tessera` everywhere)."""

import os
from pathlib import Path

from pyspark.sql import SparkSession

from tessera_core.settings import Settings

# Keep in step with TESSERA_SPARK_ICEBERG_PACKAGES in .env.example (same Iceberg version).
ICEBERG_RUNTIME = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.1"
# Same driver version the JVM services use (Spring Boot BOM): for JDBC reads of the security master.
POSTGRES_JDBC = "org.postgresql:postgresql:42.7.14"
_EXTENSIONS = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
# Same OpenLineage version as the Airflow provider's client (constraints: openlineage-python 1.52).
OPENLINEAGE_SPARK = "io.openlineage:openlineage-spark_2.12:1.52.0"


def openlineage_conf(url: str | None) -> dict[str, str]:
    """Spark settings that emit OpenLineage run events to Marquez (P06 step 15), or none when
    TESSERA_OPENLINEAGE_URL is unset. A SparkListener walks each query's logical plan: Iceberg
    reads become input datasets, the write becomes the output, with column lineage. The HTTP
    transport is fire-and-forget with a timeout, so a Marquez outage never fails a job."""
    if not url:
        return {}
    return {
        "spark.extraListeners": "io.openlineage.spark.agent.OpenLineageSparkListener",
        "spark.openlineage.transport.type": "http",
        "spark.openlineage.transport.url": url,
        "spark.openlineage.transport.timeoutInMillis": "5000",
        "spark.openlineage.namespace": "tessera",
    }


def local_session(warehouse: Path) -> SparkSession:
    """A small local session with a FILE-based Iceberg catalog called `tessera`: no Docker, no S3.

    Used by tests (and usable offline). Same SQL as production; only the catalog type differs.
    """
    cat = "spark.sql.catalog.tessera"
    return (
        SparkSession.builder.appName("tessera-local")
        .master("local[2]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "2")  # tiny test data: avoid 200 empty tasks
        .config("spark.sql.session.timeZone", "UTC")
        # The JVM itself in UTC too: JDBC sends the JVM zone to Postgres, which rejects the
        # laptop's legacy "Asia/Calcutta" (the same bug as S06 and S09).
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.executor.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.jars.packages", ICEBERG_RUNTIME)
        .config("spark.sql.extensions", _EXTENSIONS)
        .config(cat, "org.apache.iceberg.spark.SparkCatalog")
        .config(f"{cat}.type", "hadoop")
        .config(f"{cat}.warehouse", warehouse.as_uri())
        .getOrCreate()
    )


def build_session(
    settings: Settings, app_name: str, extra_packages: tuple[str, ...] = ()
) -> SparkSession:
    """The real session: Iceberg REST catalog (pointers in Postgres), files in S3 (SeaweedFS
    locally). Same settings as P00's hello_iceberg, with the P02 memory limits."""
    cat = "spark.sql.catalog.tessera"
    lineage = openlineage_conf(os.environ.get("TESSERA_OPENLINEAGE_URL"))
    packages = (settings.spark_iceberg_packages, *extra_packages)
    if lineage:
        packages = (*packages, OPENLINEAGE_SPARK)
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.driver.memory", "2g")  # P02 "Running it on an 8 GB laptop"
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        # The JVM itself in UTC too: JDBC sends the JVM zone to Postgres, which rejects the
        # laptop's legacy "Asia/Calcutta" (the same bug as S06 and S09).
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.executor.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.jars.packages", ",".join(packages))
        .config("spark.sql.extensions", _EXTENSIONS)
        .config(cat, "org.apache.iceberg.spark.SparkCatalog")
        .config(f"{cat}.type", "rest")
        .config(f"{cat}.uri", settings.iceberg_rest_uri)
        .config(f"{cat}.warehouse", "s3://warehouse/")
        .config(f"{cat}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"{cat}.s3.endpoint", settings.s3_endpoint)
        .config(f"{cat}.s3.path-style-access", "true")
        .config(f"{cat}.s3.access-key-id", settings.s3_access_key.get_secret_value())
        .config(f"{cat}.s3.secret-access-key", settings.s3_secret_key.get_secret_value())
        .config(f"{cat}.client.region", settings.s3_region)
    )
    for key, value in lineage.items():
        builder = builder.config(key, value)
    return builder.getOrCreate()

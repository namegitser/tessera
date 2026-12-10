"""Shared fixtures for pipeline specs: a local Spark session with a file-based Iceberg catalog."""

import os
import re
import subprocess
from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from spark_jobs.common.contracts import create_tables
from spark_jobs.common.spark_session import local_session
from tests_paths import TABLES


def _java_major() -> int:
    """Major version of the Java Spark will use: $JAVA_HOME/bin/java, else `java` on PATH."""
    home = os.environ.get("JAVA_HOME")
    java = str(Path(home) / "bin" / "java") if home else "java"
    out = subprocess.run([java, "-version"], capture_output=True, text=True, check=True).stderr  # noqa: S603
    match = re.search(r'version "(\d+)', out)
    return int(match.group(1)) if match else 0


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    if _java_major() != 17:
        pytest.exit(
            "Spark 3.5 needs JDK 17 (decision #1): run `make test`, or set JAVA_HOME to a JDK 17"
        )
    # Python UDFs run in separate worker processes that import our modules by name; they
    # inherit the environment, not pytest's sys.path: put pipelines/ on PYTHONPATH (as make does).
    pipelines = str(Path(__file__).resolve().parents[1])
    os.environ["PYTHONPATH"] = os.pathsep.join(
        p for p in (pipelines, os.environ.get("PYTHONPATH")) if p
    )
    session = local_session(tmp_path_factory.mktemp("warehouse"))
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def tables(spark: SparkSession) -> list[str]:
    """Fresh, empty tables for every test (drops what the previous test wrote)."""
    for namespace in (
        "bronze",
        "meta",
        "reference",
        "market",
        "trading",
        "accounting",
        "ops_mart",
        "recon",
        "credit",
        "risk_mart",
        "ml_features",
    ):
        for row in (
            spark.sql(f"SHOW TABLES IN tessera.{namespace}").collect()
            if _exists(spark, namespace)
            else []
        ):
            spark.sql(f"DROP TABLE tessera.{namespace}.{row.tableName} PURGE")
    return create_tables(spark, TABLES)


def _exists(spark: SparkSession, namespace: str) -> bool:
    return any(r.namespace == namespace for r in spark.sql("SHOW NAMESPACES IN tessera").collect())

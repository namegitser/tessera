"""Manifest state machine for counterparty files whose bronze rows are lines or cells (P05).

load_bronze.load_file serves vendor files whose bronze columns are all strings. Counterparty files
land as one row per LINE (fixed-width) or per CELL (XLSX) with typed metadata (line numbers, a
map of raw fields), and they can end in two more states than vendor files:

    same bytes seen for this date already?  -> return that verdict, write nothing (re-run)
    same bytes seen for ANOTHER date?       -> SKIPPED_DUPLICATE row (load_bronze convention)
    else RECEIVED -> check (parse + structure)
         REJECTED_SCHEMA  layout drift: nothing is loaded (landing keeps the bytes for a v2 re-run)
         otherwise        insert-only MERGE into bronze -> LOADED
                          -> VALIDATED, QUARANTINED (control totals) or FAILED (missing values)

Bronze stays append-only: the MERGE has only WHEN NOT MATCHED THEN INSERT, keyed on
(_ingest_id, row keys), so a re-run inserts nothing.
"""

import hashlib
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import (
    DateType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from extractors.common.landing import ingest_id
from spark_jobs.ingest.load_bronze import (
    _MANIFEST_SCHEMA,
    MANIFEST,
    LandedFile,
    LoadResult,
    _merge_manifest,
)
from tessera_core.bronze import ingest_date

# Verdicts. Not LOADED: a run that died after loading re-checks (its bronze MERGE inserts nothing).
FINAL = ("VALIDATED", "QUARANTINED", "REJECTED_SCHEMA", "FAILED")


@dataclass(frozen=True)
class Checked:
    """A file's verdict and its bronze rows (business columns only, in `schema` order)."""

    status: str  # VALIDATED, QUARANTINED, FAILED, REJECTED_SCHEMA
    rows: list[tuple[Any, ...]] | None  # None when nothing may be loaded (REJECTED_SCHEMA)
    error: str | None = None


def load_checked_file(
    spark: SparkSession,
    source: str,
    table: str,
    schema: StructType,
    row_keys: tuple[str, ...],
    landed: LandedFile,
    schema_version: int,
    check: Callable[[], Checked],
    job_run_id: str,
) -> LoadResult:
    """Run one landed file through the state machine; idempotent per (file, business date).

    `row_keys` are the business columns that make a row unique within the file: (_line_no,) for
    a statement, (sheet, cell_ref) for a workbook.
    """
    file_id = ingest_id(source, landed.checksum)

    def manifest(
        status: str, rows: int | None = None, error: str | None = None, row_id: str = file_id
    ) -> None:
        row = (
            row_id,
            source,
            landed.key,
            landed.checksum,
            landed.size_bytes,
            rows,
            landed.received_at,
            landed.business_date,
            status,
            schema_version,
            error,
            job_run_id,
        )
        _merge_manifest(
            spark, spark.createDataFrame([row], _MANIFEST_SCHEMA), insert_only=row_id != file_id
        )

    previous = (
        spark.table(MANIFEST)
        .where(col("ingest_id") == file_id)
        .select("status", "business_date", "row_count")
        .collect()
    )
    if previous and previous[0].status in FINAL:
        if previous[0].business_date == landed.business_date:  # a re-run: same verdict, no writes
            return LoadResult(file_id, previous[0].status, previous[0].row_count)
        skip_id = hashlib.sha256(
            f"{source}|{landed.checksum}|{landed.business_date}|SKIPPED_DUPLICATE".encode()
        ).hexdigest()
        manifest(
            "SKIPPED_DUPLICATE", error=f"same bytes as {previous[0].business_date}", row_id=skip_id
        )
        return LoadResult(skip_id, "SKIPPED_DUPLICATE", None)

    manifest("RECEIVED")
    checked = check()
    if checked.rows is None:
        manifest(checked.status, error=checked.error)
        return LoadResult(file_id, checked.status, None)

    metadata = [
        ("_ingest_id", file_id, StringType()),
        ("_source", source, StringType()),
        ("_file_name", landed.key, StringType()),
        ("_received_at", landed.received_at, TimestampType()),
        ("_business_date", landed.business_date, DateType()),
        ("_schema_version", schema_version, IntegerType()),
        ("_ingest_date", ingest_date(landed.received_at), DateType()),
    ]
    full = StructType([StructField(n, t, False) for n, _, t in metadata] + schema.fields)
    values = tuple(v for _, v, _ in metadata)
    staged = spark.createDataFrame([values + row for row in checked.rows], full)
    staged.createOrReplaceTempView("staged_file_bronze")
    on_rows = " AND ".join(f"t.{k} = s.{k}" for k in row_keys)
    spark.sql(f"""
        MERGE INTO {table} t
        USING staged_file_bronze s
        ON t._ingest_id = s._ingest_id AND {on_rows}
        WHEN NOT MATCHED THEN INSERT *
    """)  # noqa: S608 (identifiers from code; values in a temp view)
    loaded = spark.table(table).where(col("_ingest_id") == file_id).count()
    manifest("LOADED", rows=loaded)
    manifest(checked.status, rows=loaded, error=checked.error)
    return LoadResult(file_id, checked.status, loaded)

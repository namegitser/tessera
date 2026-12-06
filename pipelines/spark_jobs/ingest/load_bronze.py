"""Generic file -> bronze loader driven by a source contract (P02 deep dive §1-§3).

    make ingest SOURCE=fred.sofr DATE=2026-03-16   # the extractor lands bytes, then this loads

One landed file goes through the manifest state machine:

    already LOADED/VALIDATED? -> SKIPPED_DUPLICATE (own audit row; notes the original date)
    else RECEIVED -> parse (strings) -> insert-only MERGE into bronze -> LOADED -> checks
         -> VALIDATED or FAILED

Idempotent by construction: `_ingest_id` = sha256(source | checksum), the bronze MERGE has only
`WHEN NOT MATCHED THEN INSERT`, and every manifest write is a MERGE on `ingest_id`.
"""

import csv
import hashlib
import io
import json
import zipfile
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, lit
from pyspark.sql.types import (
    DateType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from extractors.common.landing import checksum, ingest_id
from spark_jobs.common.contracts import SourceContract
from tessera_core.bronze import ingest_date

MANIFEST = "tessera.meta.ingestion_manifest"
DONE = ("LOADED", "VALIDATED")  # a file in one of these states is never loaded again


@dataclass(frozen=True)
class LoadResult:
    ingest_id: str
    status: str  # VALIDATED, FAILED or SKIPPED_DUPLICATE
    row_count: int | None


def _fred_json(contract: SourceContract, raw: bytes) -> list[dict[str, str | None]]:
    """FRED observations: values stay strings; "." (no observation) is kept as sent."""
    observations = json.loads(raw)["observations"]
    return [
        {"series_id": contract.options["series_id"], "date": o["date"], "value": o["value"]}
        for o in observations
    ]


def _csv(contract: SourceContract, raw: bytes) -> list[dict[str, str | None]]:
    """CSV with a header row, read BY COLUMN NAME: a renamed or missing column raises KeyError
    (the layout changed) instead of silently shifting values into the wrong columns."""
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))  # -sig: tolerate a BOM
    return [{c: row[c] for c in contract.columns} for row in reader]


def _csv_zip(contract: SourceContract, raw: bytes) -> list[dict[str, str | None]]:
    """A zip holding one CSV (NSE bhavcopy): the zip is what was landed; parse its CSV."""
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        return _csv(contract, archive.read(archive.namelist()[0]))


def _sec_tickers_json(contract: SourceContract, raw: bytes) -> list[dict[str, str | None]]:
    """SEC {"fields": [...], "data": [[...], ...]}: pair fields with each row; values as text."""
    doc = json.loads(raw)
    rows = [dict(zip(doc["fields"], values, strict=True)) for values in doc["data"]]
    return [{c: None if row[c] is None else str(row[c]) for c in contract.columns} for row in rows]


PARSERS: dict[str, Callable[[SourceContract, bytes], list[dict[str, str | None]]]] = {
    "fred_json": _fred_json,
    "csv": _csv,
    "csv_zip": _csv_zip,
    "sec_tickers_json": _sec_tickers_json,
}

_MANIFEST_SCHEMA = StructType(
    [
        StructField("ingest_id", StringType(), False),
        StructField("source", StringType(), False),
        StructField("file_name", StringType(), False),
        StructField("checksum_sha256", StringType(), False),
        StructField("size_bytes", LongType(), False),
        StructField("row_count", LongType(), True),
        StructField("received_at", TimestampType(), False),
        StructField("business_date", DateType(), False),
        StructField("status", StringType(), False),
        StructField("schema_version", IntegerType(), False),
        StructField("error", StringType(), True),
        StructField("job_run_id", StringType(), False),
    ]
)


@dataclass(frozen=True)
class LandedFile:
    """What the manifest records about one landed object (its bytes may stay on disk)."""

    key: str  # landing/<source>/<business_date>/<file_name>
    checksum: str  # sha256 of the exact bytes
    size_bytes: int
    business_date: date
    received_at: datetime  # UTC


def load_landed_file(
    spark: SparkSession,
    contract: SourceContract,
    raw: bytes,
    landing_key: str,
    business_date: date,
    received_at: datetime,
    job_run_id: str,
) -> LoadResult:
    """Register, load and validate one small landed file held in memory (vendor CSV/JSON)."""
    landed = LandedFile(landing_key, checksum(raw), len(raw), business_date, received_at)
    return load_file(
        spark,
        contract,
        landed,
        lambda: rows_frame(spark, contract, PARSERS[contract.format](contract, raw)),
        job_run_id,
    )


def rows_frame(
    spark: SparkSession, contract: SourceContract, rows: list[dict[str, str | None]]
) -> DataFrame:
    """Parsed rows -> a DataFrame of the contract's columns, all strings (bronze stores text)."""
    schema = StructType([StructField(c, StringType(), True) for c in contract.columns])
    return spark.createDataFrame([tuple(r.get(c) for c in contract.columns) for r in rows], schema)


def load_file(
    spark: SparkSession,
    contract: SourceContract,
    landed: LandedFile,
    parse: Callable[[], DataFrame],
    job_run_id: str,
) -> LoadResult:
    """The manifest state machine for one landed file; idempotent per file.

    `parse` returns the file's rows as the contract's string columns. Small files are parsed in
    memory (rows_frame); a large one (N-PORT) can stream to Parquet and return a frame over it.
    """
    file_id = ingest_id(contract.source, landed.checksum)
    business_date = landed.business_date

    def manifest(
        status: str, row_count: int | None = None, error: str | None = None, row_id: str = file_id
    ) -> None:
        row = (
            row_id,
            contract.source,
            landed.key,
            landed.checksum,
            landed.size_bytes,
            row_count,
            landed.received_at,
            business_date,
            status,
            contract.schema_version,
            error,
            job_run_id,
        )
        _merge_manifest(
            spark, spark.createDataFrame([row], _MANIFEST_SCHEMA), insert_only=row_id != file_id
        )

    # 1. Same bytes already loaded (today or another day)? Record the skip and stop.
    previous = (
        spark.table(MANIFEST)
        .where(col("ingest_id") == file_id)
        .select("status", "business_date")
        .collect()
    )
    if previous and previous[0].status in DONE:
        skip_id = hashlib.sha256(
            f"{contract.source}|{landed.checksum}|{business_date}|SKIPPED_DUPLICATE".encode()
        ).hexdigest()
        manifest(
            "SKIPPED_DUPLICATE",
            error=f"same bytes as {previous[0].business_date} ({previous[0].status})",
            row_id=skip_id,
        )
        return LoadResult(skip_id, "SKIPPED_DUPLICATE", None)

    # 2. Register, 3. parse into strings by explicit column names.
    manifest("RECEIVED")
    try:
        rows = parse()
    except (
        KeyError,
        ValueError,
    ) as e:  # missing field, bad JSON/CSV/XML: the vendor changed the layout
        manifest("FAILED", error=f"parse error: {e!r}")
        return LoadResult(file_id, "FAILED", None)

    # 4. Insert-only MERGE: bronze is append-only by construction; a re-run inserts nothing.
    staged = rows.select(
        lit(file_id).alias("_ingest_id"),
        lit(contract.source).alias("_source"),
        lit(landed.key).alias("_file_name"),
        lit(landed.received_at).cast(TimestampType()).alias("_received_at"),
        lit(business_date).cast(DateType()).alias("_business_date"),
        lit(contract.schema_version).cast(IntegerType()).alias("_schema_version"),
        lit(ingest_date(landed.received_at)).cast(DateType()).alias("_ingest_date"),
        *[col(c).cast(StringType()) for c in contract.columns],
    )
    staged.createOrReplaceTempView("staged_bronze")
    spark.sql(f"""
        MERGE INTO {contract.bronze_table} t
        USING staged_bronze s
        ON t._ingest_id = s._ingest_id AND t._source = s._source
        WHEN NOT MATCHED THEN INSERT *
    """)

    # 5. LOADED with the row count as bronze holds it, 6. structure checks.
    loaded = spark.table(contract.bronze_table).where(col("_ingest_id") == file_id).count()
    manifest("LOADED", row_count=loaded)
    problem = _structure_problem(spark, contract, file_id, loaded)
    manifest("FAILED" if problem else "VALIDATED", row_count=loaded, error=problem)
    return LoadResult(file_id, "FAILED" if problem else "VALIDATED", loaded)


def _structure_problem(
    spark: SparkSession, contract: SourceContract, file_id: str, loaded: int
) -> str | None:
    """Structure checks (blueprint §4.4): rows arrived, and every required column has a value."""
    if loaded == 0:  # empty is only fine where the contract says so (e.g. corporate actions)
        return None if contract.options.get("allow_empty") == "True" else "no rows in file"
    rows = spark.table(contract.bronze_table).where(col("_ingest_id") == file_id)
    missing = [c for c in contract.required if rows.where(col(c).isNull()).limit(1).count() > 0]
    return f"required columns with nulls: {missing}" if missing else None


def _merge_manifest(spark: SparkSession, row: DataFrame, insert_only: bool) -> None:
    row.createOrReplaceTempView("manifest_row")
    update = (
        ""
        if insert_only
        else """
        WHEN MATCHED THEN UPDATE SET status = s.status, row_count = s.row_count, error = s.error,
                                     job_run_id = s.job_run_id"""
    )
    spark.sql(f"""
        MERGE INTO {MANIFEST} t USING manifest_row s ON t.ingest_id = s.ingest_id{update}
        WHEN NOT MATCHED THEN INSERT *
    """)


def main() -> None:
    """Load the landed file for --source/--date (the second half of `make ingest`)."""
    import argparse
    import uuid
    from datetime import UTC
    from pathlib import Path

    from extractors.common.landing import S3Store, landing_key
    from spark_jobs.common.contracts import load_source_contract
    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description="Load one landed file into bronze")
    parser.add_argument("--source", required=True)
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args()

    settings = Settings()
    contract = load_source_contract(
        Path(__file__).resolve().parents[3] / "contracts" / "sources" / f"{args.source}.yaml"
    )
    key = landing_key(contract.source, args.date, contract.options["file_name"])
    raw, meta = S3Store(settings).get(key)
    received_at = datetime.fromisoformat(meta["received-at"])

    spark = build_session(settings, f"load_bronze:{contract.source}")
    spark.sparkContext.setLogLevel("WARN")
    run_id, started = (
        str(uuid.uuid4()),
        datetime.now(UTC),
    )  # a run's identity, not data: random is fine
    result = load_landed_file(spark, contract, raw, key, args.date, received_at, run_id)
    _record_run(
        spark,
        run_id,
        f"load_bronze:{contract.source}",
        args.date,
        started,
        "SUCCESS" if result.status != "FAILED" else "FAILED",
    )
    print(
        f"{contract.source} {args.date}: {result.status} rows={result.row_count} "
        f"ingest_id={result.ingest_id[:12]}..."
    )


def _record_run(
    spark: SparkSession,
    run_id: str,
    job: str,
    business_date: date,
    started: datetime,
    status: str,
    knowledge_cutoff: datetime | None = None,
) -> None:
    """One row in meta.job_runs (contract: meta.job_runs.yaml); P06 fills the Airflow columns."""
    from datetime import UTC

    from spark_jobs.common.run_context import airflow_ids

    ended = datetime.now(UTC)
    values = {
        "run_id": run_id,
        "job_name": job,
        "business_date": business_date,
        "status": status,
        "started_at": started,
        "ended_at": ended,
        "duration_s": (ended - started).total_seconds(),
        "knowledge_cutoff": knowledge_cutoff,  # k the run used (ADR 0013); P03 copies it to NAV
    }
    ids = airflow_ids()  # the Airflow task running this job (P06), when there is one
    values |= {k: ids[k] for k in ("dag_id", "task_id", "try_number")}
    # Build the row with the table's FULL schema: columns this job doesn't know (dag_id, task_id,
    # ... filled by Airflow from P06) are null. Iceberg rejects an append that omits columns.
    schema = spark.table("tessera.meta.job_runs").schema
    row = spark.createDataFrame([tuple(values.get(f.name) for f in schema.fields)], schema)
    row.writeTo("tessera.meta.job_runs").append()  # each run is a new fact: nothing to dedupe


if __name__ == "__main__":
    main()

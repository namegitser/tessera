"""docs.documents (Postgres) -> bronze.documents, append-only and idempotent (P10 step 6).

    make documents-bronze

Lands only documents bronze has not seen (anti-join on document_id), so a re-run adds nothing and
bronze is never updated or deleted. _received_at is when intake first saw the document.
"""

from datetime import UTC
from typing import Any

from pyspark.sql import SparkSession

TABLE = "tessera.bronze.documents"
COLUMNS = [
    "document_id",
    "s3_uri",
    "file_name",
    "content_type",
    "channel",
    "sender",
    "subject",
    "message_id",
    "size_bytes",
]


def land(spark: SparkSession, rows: list[dict[str, Any]]) -> int:
    """Append the rows whose document_id is new; returns how many were added."""
    seen = {r.document_id for r in spark.table(TABLE).select("document_id").collect()}
    new = [r for r in rows if r["document_id"] not in seen]
    if not new:
        return 0
    staged = [
        {c: r[c] for c in COLUMNS}
        | {
            "_ingest_id": r["document_id"],
            "_source": "docs.documents",
            "_file_name": r["file_name"],
            "_received_at": r["received_at"].astimezone(UTC),
            "_business_date": r["received_at"].date(),
            "_schema_version": 1,
            "_ingest_date": r["received_at"].date(),
        }
        for r in new
    ]
    schema = spark.table(TABLE).schema
    spark.createDataFrame(
        [tuple(s.get(f.name) for f in schema.fields) for s in staged], schema
    ).writeTo(TABLE).append()
    return len(new)


def main() -> None:  # pragma: no cover (needs the live stack)
    import psycopg

    from spark_jobs.common.incidents import ops_dsn
    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    with psycopg.connect(ops_dsn()) as conn:
        cur = conn.execute(f"SELECT {', '.join(COLUMNS)}, received_at FROM docs.documents")  # noqa: S608
        names = [d.name for d in cur.description or []]
        rows = [dict(zip(names, r, strict=True)) for r in cur.fetchall()]
    spark = build_session(Settings(), "documents_to_bronze")
    print(f"bronze.documents: {land(spark, rows)} added of {len(rows)} known")


if __name__ == "__main__":
    main()

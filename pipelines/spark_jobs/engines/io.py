"""Writing one slice of an engine table atomically (P03).

`writeTo(t).overwrite(filter)` replaces whole data files, so Iceberg refuses it when the filter
is on a non-partition column and matches only some rows of a file ("Cannot delete file where
some, but not all, rows match filter"): e.g. one engine's rows of a day in
accounting.engine_exceptions, or the fee lines of a day in the journal. `replace_slice` does it
as ONE MERGE: update/insert the new rows and delete the slice's rows that are no longer produced,
in a single commit.
"""

from typing import Any

from pyspark.sql import SparkSession


def replace_slice(
    spark: SparkSession, table: str, rows: list[dict[str, Any]], slice_sql: str, keys: list[str]
) -> None:
    """Make the rows of `table` matching `slice_sql` (written with a `t.` prefix) equal `rows`."""
    schema = spark.table(table).schema
    frame = spark.createDataFrame(
        [tuple(r.get(f.name) for f in schema.fields) for r in rows], schema
    )
    frame.createOrReplaceTempView("slice_staged")
    on = " AND ".join(f"t.{k} <=> s.{k}" for k in keys)  # null-safe: keys may be NULL
    spark.sql(f"""
        MERGE INTO {table} t USING slice_staged s ON {on}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE AND ({slice_sql}) THEN DELETE
    """)  # noqa: S608 (identifiers and the slice predicate come from engine code, not input)

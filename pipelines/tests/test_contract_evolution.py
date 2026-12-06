"""Additive contract evolution (P08: prediction columns on ops_mart.fact_break).

A new NULLABLE column in a contract is added to an existing table (non-breaking); a new NOT NULL
column is refused, because rows already in the table would violate it.
"""

import pytest
from pyspark.sql import SparkSession

from spark_jobs.common.contracts import add_missing_columns

BASE = {
    "table": "tessera.ops_mart.evolution_demo",
    "layer": "gold",
    "columns": [{"name": "k", "type": "string", "nullable": False}],
}


def test_new_nullable_columns_are_added_and_not_null_ones_refused(
    spark: SparkSession, tables: list[str]
) -> None:
    spark.sql("CREATE TABLE tessera.ops_mart.evolution_demo (k string NOT NULL) USING iceberg")
    spark.sql("INSERT INTO tessera.ops_mart.evolution_demo VALUES ('a')")
    v2 = BASE | {"columns": [*BASE["columns"], {"name": "score", "type": "double", "doc": "new"}]}
    assert add_missing_columns(spark, v2) == ["score"]
    assert add_missing_columns(spark, v2) == []  # idempotent
    row = spark.table("tessera.ops_mart.evolution_demo").first()
    assert row is not None and row.score is None  # old rows read the new column as NULL
    v3 = v2 | {"columns": [*v2["columns"], {"name": "must", "type": "int", "nullable": False}]}
    with pytest.raises(ValueError, match="breaking change"):
        add_missing_columns(spark, v3)

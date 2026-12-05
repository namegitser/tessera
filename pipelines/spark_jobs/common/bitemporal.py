"""Bitemporal writes for silver facts (blueprint §5.5; P02 deep dive §6, §10).

Every correctable fact keeps both clocks: valid time (the business date it is about) and
knowledge time (known_from / known_to: when Tessera believed it). A correction never overwrites:
it closes the current version (known_to = the new version's known_from) and inserts the new one,
so "what did we believe at time k?" stays answerable forever.
"""

from dataclasses import dataclass
from datetime import date, datetime

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as func


@dataclass(frozen=True)
class MergeCounts:
    inserted: int  # new keys plus new versions of changed keys
    closed: int  # previous versions whose known_to was set


def bitemporal_merge(
    spark: SparkSession, table: str, staged: DataFrame, keys: list[str], values: list[str]
) -> MergeCounts:
    """New key -> insert; changed values -> close the current version (known_to) and insert the new
    one; unchanged -> nothing. `staged` carries known_from (bronze _received_at) and _ingest_id."""
    # 1. One candidate per key: the most recently received version.
    latest = Window.partitionBy(*keys).orderBy(func.col("known_from").desc())
    candidates = (
        staged.withColumn("_rank", func.row_number().over(latest)).where("_rank = 1").drop("_rank")
    )

    # 2. Compare with what we currently believe. <=> is null-safe equality.
    current = spark.table(table).where("is_current").select(*keys, *values, "known_from")
    joined = candidates.alias("s").join(current.alias("t"), keys, "left")
    same = " AND ".join(f"s.{v} <=> t.{v}" for v in values)
    new = joined.where("t.known_from IS NULL").select("s.*")  # no current version: a new key
    changed = joined.where(
        f"t.known_from IS NOT NULL AND NOT ({same}) AND s.known_from > t.known_from"
    ).select("s.*")

    # 3. Materialise: a DataFrame re-reads the target each time it is used (lazy evaluation).
    new_rows = spark.createDataFrame(new.collect(), new.schema)
    changed_rows = spark.createDataFrame(changed.collect(), changed.schema)
    n_new, n_changed = new_rows.count(), changed_rows.count()
    if n_new + n_changed == 0:
        return MergeCounts(0, 0)

    # 4. One atomic MERGE ("two-row staging"): a changed key appears once with its merge key (to
    #    close the current version) and once with a NULL key (never matches: inserts the new one).
    merge_key = func.concat_ws("|", *[func.col(k).cast("string") for k in keys])
    staged_union = changed_rows.withColumn("_mk", merge_key).unionByName(
        new_rows.unionByName(changed_rows).withColumn("_mk", func.lit(None).cast("string"))
    )
    staged_union.createOrReplaceTempView("bitemporal_staged")
    target_key = "concat_ws('|', " + ", ".join(f"CAST(t.{k} AS STRING)" for k in keys) + ")"
    columns = [c for c in spark.table(table).columns if c not in ("known_to", "is_current")]
    spark.sql(f"""
        MERGE INTO {table} t
        USING bitemporal_staged s
        ON {target_key} = s._mk AND t.is_current
        WHEN MATCHED THEN UPDATE SET t.known_to = s.known_from, t.is_current = false
        WHEN NOT MATCHED THEN
          INSERT ({", ".join(columns)}, known_to, is_current)
          VALUES ({", ".join(f"s.{c}" for c in columns)}, NULL, true)
    """)  # noqa: S608 (identifiers from code and the table's own schema; values in a temp view)
    return MergeCounts(n_new + n_changed, n_changed)


def as_of(df: DataFrame, k: datetime) -> DataFrame:
    """Versions believed at instant k: known_from <= k < known_to, known_to NULL = +infinity.

    Half-open on purpose: at the exact instant of a correction the new version is visible and
    the old one is not, so no instant ever sees two versions of one fact.
    """
    at = func.lit(k).cast("timestamp")
    return df.where(
        (func.col("known_from") <= at)
        & (func.col("known_to").isNull() | (func.col("known_to") > at))
    )


def restatement_diff(
    df: DataFrame, d: date, k: datetime, date_column: str = "trade_date"
) -> DataFrame:
    """The versions that explain "believed at k" vs "believed now" for facts dated <= d: those
    learned after k (still believed) and those believed at k but replaced since."""
    at = func.lit(k).cast("timestamp")
    learned_after = func.col("known_to").isNull() & (func.col("known_from") > at)
    replaced = (
        (func.col("known_from") <= at)
        & func.col("known_to").isNotNull()
        & (func.col("known_to") > at)
    )
    return df.where((func.col(date_column) <= func.lit(d)) & (learned_after | replaced))

"""Spec for Iceberg maintenance (P02 step 14): compaction and expiry keep bitemporal answers."""

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

from pyspark.sql import SparkSession

from engine_fixtures import insert
from spark_jobs.common.bitemporal import as_of
from spark_jobs.conform.trades import TRADES, conform_trades
from spark_jobs.maintenance.iceberg_maintenance import maintain
from tessera_core.knowledge import cutoff
from trade_events import DAY1, STOCK_A, Topic, at, event, securities, worked_example


def _files(spark: SparkSession) -> int:
    return int(spark.sql(f"SELECT count(*) FROM {TRADES}.files").collect()[0][0])


def _snapshots(spark: SparkSession) -> int:
    return int(spark.sql(f"SELECT count(*) FROM {TRADES}.snapshots").collect()[0][0])


def _as_was(spark: SparkSession) -> Decimal:
    view = as_of(spark.table(TRADES), cutoff(DAY1))
    total = view.where(f"trade_date <= DATE '{DAY1}' AND security_id = '{STOCK_A}'").agg(
        {"signed_quantity": "sum"}
    )
    return Decimal(total.collect()[0][0])


def test_compaction_and_expiry_keep_the_as_was_answer(
    spark: SparkSession, tables: list[str]
) -> None:
    securities(spark)
    topic = Topic(spark)
    worked_example(topic)
    topic.sink()
    conform_trades(spark, datetime(2026, 3, 31, tzinfo=UTC))
    # 20 small runs of one more Stock A trade each, known on 18 March: after k(16 March), so
    # the as-was answer stays 1,200 while the table gathers small files and snapshots.
    for i in range(20):
        topic.send(event(5000 + i, trade_id=f"TR-S{i:03d}"), at(18, 9, i))
        topic.sink()
        conform_trades(spark, datetime(2026, 3, 31, tzinfo=UTC))
    files_before, snapshots_before = _files(spark), _snapshots(spark)
    assert _as_was(spark) == Decimal(1200)

    # Retention 0 and keep only the last snapshot: every older snapshot is expired. (The real
    # clock: Iceberg refuses an orphan cut-off within 24 h of it, a guard for in-flight writes.)
    result = maintain(spark, TRADES, datetime.now(UTC), retention=timedelta(0), keep_last=1)

    assert result.files_rewritten > 0 and _files(spark) < files_before
    assert _snapshots(spark) < snapshots_before
    assert _as_was(spark) == Decimal(1200)  # knowledge time is in the rows, not in snapshots


def test_maintenance_preserves_tagged_snapshot(spark: SparkSession, tables: list[str]) -> None:
    """P06 step 20: an ML training run tags the snapshot it read (Phase 08); expiry must keep it,
    or the training set could never be rebuilt. Iceberg keeps every snapshot a tag references."""
    table = "tessera.meta.dq_results"
    for i in range(3):  # three commits = three snapshots
        insert(
            spark,
            table,
            [{"dq_result_id": f"r{i}", "business_date": date(2026, 3, 16), "check_name": "spec",
              "status": "PASS"}],
        )  # fmt: skip
    first = spark.sql(f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at").first()
    assert first is not None
    tagged = int(first.snapshot_id)
    spark.sql(f"ALTER TABLE {table} CREATE TAG train_spec AS OF VERSION {tagged} RETAIN 365 DAYS")

    maintain(spark, table, datetime.now(UTC), retention=timedelta(0), keep_last=1)

    ids = {
        int(r.snapshot_id)
        for r in spark.sql(f"SELECT snapshot_id FROM {table}.snapshots").collect()
    }
    assert tagged in ids
    as_tagged = spark.sql(f"SELECT count(*) FROM {table} VERSION AS OF 'train_spec'").first()
    assert as_tagged is not None and as_tagged[0] == 1  # time travel to the tag still works

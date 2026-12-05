"""Spec for Iceberg maintenance (P02 step 14): compaction and expiry keep bitemporal answers."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

from pyspark.sql import SparkSession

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

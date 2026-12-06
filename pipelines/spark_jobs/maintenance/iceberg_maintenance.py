"""Iceberg table maintenance (P02 step 14; deep dive §15).

    make maintenance          # every table in contracts/tables, oldest housekeeping first

Small frequent writes (a conform run every day, merge-on-read amendments) leave many small data
files, position-delete files and snapshots. Per table, in this order:
1. rewrite_data_files: compact small files (and apply deletes) into fewer, larger ones;
2. rewrite_position_delete_files: merge the delete files merge-on-read leaves behind;
3. expire_snapshots: drop snapshots older than the retention (30 days, blueprint §5.7), always
   keeping the last few; time travel then reaches back 30 days, no further;
4. remove_orphan_files: delete files no snapshot references (crashed writes), only if older than
   a safety margin longer than any job, so an in-flight write is never touched;
5. rewrite_manifests: fewer, better-clustered manifest files = faster planning.
Bitemporal history does not depend on snapshots: known_from / known_to are columns (ADR 0005),
so the as-was query gives the same answer after expiry.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta

from pyspark.sql import SparkSession

CATALOG = "tessera"
SNAPSHOT_RETENTION = timedelta(days=30)
KEEP_LAST_SNAPSHOTS = 5
ORPHAN_SAFETY = timedelta(days=3)  # far longer than any Tessera job runs


@dataclass(frozen=True)
class MaintenanceResult:
    table: str
    files_rewritten: int
    files_added: int
    delete_files_rewritten: int
    snapshots_expired: int  # data files deleted by expiry (Iceberg reports files, not snapshots)
    orphans_removed: int
    manifests_rewritten: int


def _ts(instant: datetime) -> str:
    """A SQL timestamp literal in UTC (the session zone is UTC)."""
    return f"TIMESTAMP '{instant.strftime('%Y-%m-%d %H:%M:%S')}'"


def maintain(
    spark: SparkSession,
    table: str,
    now: datetime,
    retention: timedelta = SNAPSHOT_RETENTION,
    keep_last: int = KEEP_LAST_SNAPSHOTS,
    orphan_safety: timedelta = ORPHAN_SAFETY,
) -> MaintenanceResult:
    """Run the five maintenance procedures on one table (name without the catalog prefix)."""
    call = f"CALL {CATALOG}.system"
    name = table.removeprefix(f"{CATALOG}.")
    rewritten = spark.sql(
        f"{call}.rewrite_data_files(table => '{name}', options => map('min-input-files', '2'))"
    ).first()
    deletes = spark.sql(f"{call}.rewrite_position_delete_files(table => '{name}')").first()
    expired = spark.sql(
        f"{call}.expire_snapshots(table => '{name}', older_than => {_ts(now - retention)}, "
        f"retain_last => {keep_last})"
    ).first()
    # prefix_listing: list files through the table's FileIO (S3FileIO in production), not Hadoop's
    # FileSystem, which has no s3:// scheme without hadoop-aws (found live in P06 S3).
    orphans = spark.sql(
        f"{call}.remove_orphan_files(table => '{name}', "
        f"older_than => {_ts(now - orphan_safety)}, prefix_listing => true)"
    ).count()
    manifests = spark.sql(f"{call}.rewrite_manifests(table => '{name}')").first()
    return MaintenanceResult(
        table=table,
        files_rewritten=rewritten.rewritten_data_files_count if rewritten else 0,
        files_added=rewritten.added_data_files_count if rewritten else 0,
        delete_files_rewritten=deletes.rewritten_delete_files_count if deletes else 0,
        snapshots_expired=expired.deleted_data_files_count if expired else 0,
        orphans_removed=orphans,
        manifests_rewritten=manifests.rewritten_manifests_count if manifests else 0,
    )


def main() -> None:
    import argparse
    from datetime import UTC
    from pathlib import Path

    import yaml

    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--table", help="one table (the weekly DAG runs them one by one)")
    args = parser.parse_args()
    spark = build_session(Settings(), "iceberg_maintenance")
    spark.sparkContext.setLogLevel("WARN")
    tables_dir = Path(__file__).resolve().parents[3] / "contracts" / "tables"
    now = datetime.now(UTC)  # housekeeping, not data: the clock is the right input here
    tables = [args.table] if args.table else [
        yaml.safe_load(path.read_text(encoding="utf-8"))["table"]
        for path in sorted(tables_dir.glob("*.yaml"))
    ]  # fmt: skip
    for table in tables:
        print(maintain(spark, table, now))


if __name__ == "__main__":
    main()

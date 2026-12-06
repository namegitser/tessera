"""lakehouse_maintenance: weekly Iceberg housekeeping, one table at a time (P06 deep dive §14).

Sunday 02:00 fund time, outside the close and with markets shut, so compaction rarely conflicts
with writers. One task per table (retry granularity), chained, in the `maintenance` pool (1 slot):
compaction never runs on two tables at once. Each task runs spark_jobs.maintenance.
iceberg_maintenance --table T: compact -> rewrite deletes -> expire snapshots (30 days, tagged
snapshots kept) -> remove orphans (3-day margin) -> rewrite manifests.
"""

from pathlib import Path

import pendulum
import yaml
from airflow.sdk import DAG
from common.business_date import FUND_TZ
from common.spark_task import JobOperator

# Parse-time read of ~50 small YAML files: cheap, and the table list is code-reviewed data.
CONTRACTS = Path(__file__).resolve().parents[2] / "contracts" / "tables"
TABLES = [
    yaml.safe_load(p.read_text(encoding="utf-8"))["table"] for p in sorted(CONTRACTS.glob("*.yaml"))
]

with DAG(
    dag_id="lakehouse_maintenance",
    schedule="0 2 * * 0",
    start_date=pendulum.datetime(2026, 3, 15, tz=FUND_TZ),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "tessera"},
    tags=["maintenance", "p06"],
    doc_md=__doc__,
) as dag:
    previous = None
    for table in TABLES:
        step = JobOperator(
            task_id=table.removeprefix("tessera.").replace(".", "_"),
            module="spark_jobs.maintenance.iceberg_maintenance",
            args=["--table", table],
            pool="maintenance",
            retries=1,
        )
        if previous is not None:
            previous >> step
        previous = step

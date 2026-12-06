"""ops_incident_relay: publish the incident outbox to Kafka every two minutes (P06 step 12).

The relay is one short Python process (no Spark), so it runs in the default pool, not `spark`. A
scheduled task instead of a long-running container saves memory on the laptop; MWAA or a small
ECS service would run `python -m spark_jobs.ops.incident_relay` (loop mode) the same way.
"""

from datetime import timedelta

import pendulum
from airflow.sdk import DAG
from common.spark_task import JobOperator

with DAG(
    dag_id="ops_incident_relay",
    schedule="*/2 * * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={"owner": "tessera"},
    tags=["ops", "p06"],
    doc_md=__doc__,
) as dag:
    JobOperator(
        task_id="relay",
        module="spark_jobs.ops.incident_relay",
        args=["--once"],
        pool="default_pool",
        retries=1,
        retry_delay=timedelta(seconds=30),
        execution_timeout=timedelta(minutes=5),  # venv start + imports take ~1 min locally
    )

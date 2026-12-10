"""agent_canary: daily real-model eval sample (P13 §10).

06:00 fund time, before the business day, so a provider-side change behind an unchanged model id
is caught before people rely on the agents. The task exits 1 on a drop of more than 5 points
below the 7-day median, so the incident callback opens an incident (and the SLI exporter's
gauge fires the AgentCanaryScoreDrop alert). Costs one small sample of model calls per day.
"""

from datetime import timedelta

import pendulum
from airflow.sdk import DAG
from common.business_date import FUND_TZ
from common.callbacks import incident_on_failure
from common.spark_task import JobOperator

with DAG(
    dag_id="agent_canary",
    schedule="0 6 * * 1-5",
    start_date=pendulum.datetime(2026, 12, 7, tz=FUND_TZ),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "tessera", "on_failure_callback": incident_on_failure},
    tags=["ai", "p13"],
    doc_md=__doc__,
) as dag:
    JobOperator(
        task_id="canary",
        module="tessera_agents.evals.canary",
        pool="default_pool",
        retries=0,
        execution_timeout=timedelta(minutes=45),  # a stuck run is an incident, not a hung slot
    )

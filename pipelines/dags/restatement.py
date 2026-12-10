"""restatement: re-check closed dates after a late trade (P06 step 19; deep dive §13).

Triggered over the REST API by the late-trade listener (conf {"from_date", "request_ids"}), never
on a schedule. claim (PENDING -> RUNNING, this run) -> restate (P03's run_restatement for each
affected signed-off date, IN ORDER; one task, because D+1 depends on D and mapped tasks would run
dates in parallel) -> finish (DONE). Reissuing a NAV stays a human decision (approve=False).
After restate, invalidate_answers publishes NAV_RESTATED (from_date onwards) on
ops.data_changes.v1, so the semantic cache can never serve an answer computed before it (P13 §5).
"""

import pendulum
from airflow.sdk import DAG
from common.spark_task import JobOperator

RUN = "{{ run_id }}"

with DAG(
    dag_id="restatement",
    schedule=None,
    start_date=pendulum.datetime(2026, 3, 16, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "tessera"},
    tags=["restatement", "p06"],
    doc_md=__doc__,
) as dag:
    module = "spark_jobs.ops.restatement_requests"
    claim = JobOperator(
        task_id="claim", module=module, args=["claim", "--run-id", RUN], pool="default_pool"
    )
    restate = JobOperator(task_id="restate", module=module, args=["restate", "--run-id", RUN])
    finish = JobOperator(
        task_id="finish", module=module, args=["finish", "--run-id", RUN], pool="default_pool"
    )
    invalidate = JobOperator(
        task_id="invalidate_answers",
        module="tessera_agents.cache.invalidation",
        args=[
            "publish",
            "--type",
            "NAV_RESTATED",
            "--fund",
            "TSR-MASTER",
            "--from",
            "{{ dag_run.conf['from_date'] }}",
            "--source",
            "restatement/{{ run_id }}",
        ],
        pool="default_pool",
    )
    claim >> restate >> finish
    restate >> invalidate

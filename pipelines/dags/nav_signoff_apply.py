"""nav_signoff_apply: mirror a console NAV sign-off into the books (P10 deep dive §11, step 20).

Triggered by the ops console API after a SIGNED_OFF commits (run id signoff__<date>__<book>__v<n>,
so a repeated trigger is refused by Airflow). ops.nav_signoffs stays the workflow's source of
truth; this DAG moves accounting.nav to SIGNED_OFF (APPLY is idempotent and refuses a stale NAV
version), then rebuilds ops_mart.fact_nav_daily, then publishes NAV_SIGNED_OFF on
ops.data_changes.v1 (cached answers quoting the DRAFT status are dropped, P13 §5). eod_close's
await_signoff sensor sees the new status and emits the NAV_SIGNED_OFF asset (one producer).
"""

import pendulum
from airflow.sdk import DAG, Param
from common.business_date import FUND_TZ
from common.callbacks import incident_on_failure
from common.spark_task import JobOperator, spark_task

D = "{{ params.business_date }}"

with DAG(
    dag_id="nav_signoff_apply",
    schedule=None,  # only the API (or a person) starts it
    start_date=pendulum.datetime(2026, 3, 16, tz=FUND_TZ),
    catchup=False,
    max_active_runs=1,  # two sign-offs never update accounting.nav at once
    params={
        "business_date": Param(type="string", format="date"),
        "book_id": Param("TSR-MASTER", type="string"),
        "nav_version": Param(type="integer", minimum=1),
        "maker": Param(type="string", pattern=r"^[A-Za-z0-9._-]{1,64}$"),
        "checker": Param(type="string", pattern=r"^[A-Za-z0-9._-]{1,64}$"),
    },
    default_args={"owner": "tessera", "on_failure_callback": incident_on_failure},
    tags=["close", "p10"],
    doc_md=__doc__,
) as dag:
    apply = spark_task(
        "apply_signoff",
        "spark_jobs.engines.nav_signoff",
        "--action",
        "APPLY",
        "--date",
        D,
        "--nav-version",
        "{{ params.nav_version }}",
        "--maker",
        "{{ params.maker }}",
        "--checker",
        "{{ params.checker }}",
    )
    ops_mart = spark_task(
        "refresh_fact_nav_daily",
        "spark_jobs.engines.run_engines",
        "--date",
        D,
        "--step",
        "ops_mart",
    )
    invalidate = JobOperator(
        task_id="invalidate_answers",
        module="tessera_agents.cache.invalidation",
        args=[
            "publish",
            "--type",
            "NAV_SIGNED_OFF",
            "--fund",
            "{{ params.book_id }}",
            "--from",
            D,
            "--to",
            D,
            "--source",
            "nav_signoff_apply/{{ run_id }}",
        ],
        pool="default_pool",
    )
    apply >> ops_mart >> invalidate

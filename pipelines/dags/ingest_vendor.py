"""ingest_vendor_us / ingest_vendor_in: land each vendor's end-of-day files into bronze after its
market closes (blueprint §7.2; P06 deep dive §8).

Per source: fetch (extractor: download + land the raw bytes; exit 3 = the vendor published no file,
e.g. a holiday -> skipped) -> load_bronze (Spark: bronze + manifest LOADED). eod_close's node 1
waits on that manifest, so a vendor DAG that finished means node 1 proceeds without waiting.

In AWS (TESSERA_RUNTIME=aws, Phase 14) the same three scripts run as ONE Glue Workflow per market
(on-demand trigger -> download -> land -> load); Airflow starts it and waits for it.
"""

import os
from typing import Any

import pendulum
from airflow.sdk import DAG, Asset, TaskGroup
from common.business_date import business_date
from common.datasets import VENDOR_CORP_ACTIONS, VENDOR_PRICES_IN, VENDOR_PRICES_US, VENDOR_RATES
from common.spark_task import JobOperator

NO_FILE = 3  # extractors.run: the vendor published nothing for the date


def vendor_dag(dag_id: str, cron: str, tz: str, sources: dict[str, Asset]) -> DAG:
    bd = f"{{{{ business_date(dag_run, '{tz}') }}}}"
    with DAG(
        dag_id=dag_id,
        schedule=cron,  # CronTriggerTimetable in the market's own time zone (start_date's)
        start_date=pendulum.datetime(2026, 3, 16, tz=tz),
        catchup=False,
        max_active_runs=1,
        user_defined_macros={"business_date": business_date},
        default_args={"owner": "tessera"},
        tags=["ingest", "p06"],
        doc_md=__doc__,
    ) as dag:
        if os.environ.get("TESSERA_RUNTIME") == "aws":  # pragma: no cover (Phase 14)
            _glue_workflow(dag_id, bd, list(sources.values()))
            return dag
        for source, asset in sources.items():
            with TaskGroup(source.replace(".", "_")):
                fetch = JobOperator(
                    task_id="fetch",
                    module="extractors.run",
                    args=["--source", source, "--date", bd],
                    pool="default_pool",  # network, not Spark
                    skip_exit_code=NO_FILE,
                )
                load = JobOperator(
                    task_id="load_bronze",
                    module="spark_jobs.ingest.load_bronze",
                    args=["--source", source, "--date", bd],
                    outlets=[asset],
                )
                fetch >> load
    return dag


def _glue_workflow(dag_id: str, bd: str, assets: list[Asset]) -> Any:  # pragma: no cover
    """AWS: start the market's Glue Workflow with the business date, wait until it completes."""
    from airflow.providers.amazon.aws.hooks.glue import GlueJobHook
    from airflow.sdk import task

    @task(task_id="glue_workflow", outlets=assets)
    def run(business_date: str) -> None:
        import time

        glue = GlueJobHook().conn
        name = f"tessera-{dag_id}"
        run_id = glue.start_workflow_run(Name=name, RunProperties={"business_date": business_date})
        while True:
            state = glue.get_workflow_run(Name=name, RunId=run_id["RunId"])["Run"]
            if state["Status"] == "COMPLETED":
                if state["Statistics"].get("FailedActions"):
                    raise RuntimeError(f"{name}: {state['Statistics']}")
                return
            time.sleep(60)

    return run(bd)


us = vendor_dag(
    "ingest_vendor_us",
    "0 17 * * 1-5",
    "America/New_York",
    {"yfinance.us_eod": VENDOR_PRICES_US, "yfinance.actions": VENDOR_CORP_ACTIONS,
     "fred.sofr": VENDOR_RATES},
)  # fmt: skip
india = vendor_dag(
    "ingest_vendor_in",
    "30 16 * * 1-5",
    "Asia/Kolkata",
    {"nse.bhavcopy": VENDOR_PRICES_IN, "fred.usdinr": VENDOR_RATES},
)

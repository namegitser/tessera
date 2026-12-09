"""doc_extraction_backfill: re-run extraction over stored documents (P10 deep dive §12, step 25).

Manual. SHADOW writes a comparison report (docs.backfill_results) and changes nothing; APPLY
needs a passing extraction eval, re-runs unposted documents through the real path and reports
posted ones that would change as CORRECTION_REQUIRED (history is never overwritten). The llm pool
(size 2) keeps backfills from exhausting the model budget or the rate limit.
"""

import pendulum
from airflow.sdk import DAG, Param
from common.business_date import FUND_TZ
from common.callbacks import incident_on_failure
from common.spark_task import JobOperator

with DAG(
    dag_id="doc_extraction_backfill",
    schedule=None,
    start_date=pendulum.datetime(2026, 3, 16, tz=FUND_TZ),
    catchup=False,
    max_active_runs=1,
    params={
        "mode": Param("SHADOW", enum=["SHADOW", "APPLY"]),
        "from": Param(type="string", format="date"),
        "to": Param(type="string", format="date"),
        "doc_type": Param("", type="string", pattern=r"^[A-Z_]{0,20}$"),
        "status": Param("", type="string", pattern=r"^[A-Z_]{0,20}$"),
        "expect_prompt_version": Param("", type="string", pattern=r"^[0-9a-f]{0,16}$"),
    },
    default_args={"owner": "tessera", "on_failure_callback": incident_on_failure},
    tags=["ai", "p10"],
    doc_md=__doc__,
) as dag:
    JobOperator(
        task_id="backfill",
        module="tessera_agents.extraction_backfill",
        args=[
            "--mode",
            "{{ params.mode }}",
            "--from",
            "{{ params['from'] }}",
            "--to",
            "{{ params.to }}",
            "--doc-type={{ params.doc_type }}",  # empty = no filter
            "--status={{ params.status }}",
            "--expect-prompt-version={{ params.expect_prompt_version }}",
        ],
        pool="llm",
        retries=0,  # model calls cost money; a rerun is a new backfill id, by a person
    )

"""ml_training: weekly retraining (P08 step 18; deep dive §10).

Sunday 04:00 fund time, after lakehouse_maintenance (02:00) so compaction and training never
compete. train_models pins and tags the input snapshots, trains, registers and records the gate
verdict (VALIDATED / REJECTED) on each new version; model_cards regenerates the cards. Nothing here
moves @champion: promotion is a human decision (make ml-champion), from Phase 09 via shadow and
challenger first.
"""

import pendulum
from airflow.sdk import DAG
from common.business_date import FUND_TZ
from common.callbacks import incident_on_failure
from common.spark_task import JobOperator

with DAG(
    dag_id="ml_training",
    schedule="0 4 * * 0",
    start_date=pendulum.datetime(2026, 3, 15, tz=FUND_TZ),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "tessera", "on_failure_callback": incident_on_failure},
    tags=["ml", "p08"],
    doc_md=__doc__,
) as dag:
    train = JobOperator(
        task_id="train_models", module="spark_jobs.ml_train.train_models", retries=1
    )
    cards = JobOperator(task_id="model_cards", module="tessera_models.common.model_card", retries=1)
    train >> cards

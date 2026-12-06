"""eod_close: the daily close, 13 nodes, 2 quality gates, 1 human sign-off (blueprint §7.2-7.3;
P06 deep dive §2). Airflow only orchestrates: every task runs a job from pipelines/spark_jobs.

    ingest       1 wait_for_inputs -> 2 land_broker_files -> 3 GATE 1
    build books  4 conform -> 5 apply_corporate_actions -> 6 build_books
    check        7 reconcile, 8 ml_scoring -> 9 GATE 2
    publish      10 nav_and_attribution -> 11 refresh_risk_mart, 12 nav_review_agent,
                 13 await_signoff (emits the NAV_SIGNED_OFF asset)

Placeholders (EmptyOperator) until their phase: gates 3 and 9 (P06 session 2), ml_scoring (P08),
risk (P07), the review agent (P10), and the PB-ALPHA loader/conform (hand-built, decision #30).
"""

from datetime import time

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.sdk import DAG, TaskGroup
from common.business_date import FUND_TZ, business_date, resolve_business_date
from common.datasets import NAV_SIGNED_OFF
from common.sensors import CutoffSFTPSensor, JobSensor
from common.spark_task import BD, spark_task

VENDOR_SOURCES = "yfinance.us_eod,nse.bhavcopy,fred.usdinr"
D8 = "{{ business_date(dag_run) | replace('-', '') }}"


def is_business_day(dag_run=None, **_: object) -> bool:  # type: ignore[no-untyped-def]
    """Weekends skip the whole run; a fund holiday calendar arrives with reference.calendars."""
    return resolve_business_date(dag_run).weekday() < 5


with DAG(
    dag_id="eod_close",
    schedule="30 18 * * 1-5",
    start_date=pendulum.datetime(2026, 3, 16, tz=FUND_TZ),
    catchup=False,
    max_active_runs=1,  # D needs D-1's books: dates run one after another
    user_defined_macros={"business_date": business_date},
    default_args={"owner": "tessera"},
    tags=["close", "p06"],
    doc_md=__doc__,
) as dag:
    with TaskGroup("wait_for_inputs") as wait_for_inputs:
        holiday = ShortCircuitOperator(task_id="business_day", python_callable=is_business_day)
        vendors = JobSensor(
            task_id="vendor_files_loaded",
            module="spark_jobs.ops.status",
            args=["manifest-loaded", "--date", BD, "--sources", VENDOR_SOURCES],
            cutoff=time(21, 0),
        )
        pb_alpha = CutoffSFTPSensor(
            task_id="pb_alpha_delivered",
            sftp_conn_id="sftp_tessera_ingest",
            path=f"pb_alpha/PB_ALPHA_{D8}.done",
        )
        cust_bharat = CutoffSFTPSensor(
            task_id="cust_bharat_delivered",
            sftp_conn_id="sftp_tessera_ingest",
            path=f"cust_bharat/CUST_BHARAT_{D8}.done",
        )
        holiday >> [vendors, pb_alpha, cust_bharat]

    with TaskGroup("land_broker_files") as land_broker_files:
        fetch_pb = spark_task(
            "fetch_pb_alpha", "spark_jobs.ingest.sftp_fetch", "--source", "pb_alpha", "--date", BD
        )
        fetch_cust = spark_task(
            "fetch_cust_bharat",
            "spark_jobs.ingest.sftp_fetch",
            "--source",
            "cust_bharat",
            "--date",
            BD,
        )
        custodian_bronze = spark_task(
            "custodian_bronze", "spark_jobs.ingest.load_custodian_bronze", "--date", BD
        )
        pb_bronze = EmptyOperator(task_id="pb_alpha_bronze")  # hand-built loader (decision #30)
        fetch_cust >> custodian_bronze
        fetch_pb >> pb_bronze

    gate_1 = EmptyOperator(task_id="gate_1_inputs", retries=0)  # run_gate("GATE_1"): session 2

    with TaskGroup("conform") as conform:
        trades_bronze = spark_task("trades_to_bronze", "spark_jobs.ingest.kafka_trades_to_bronze")
        trades = spark_task("conform_trades", "spark_jobs.conform.trades")
        market = spark_task("conform_market", "spark_jobs.conform.run", "--date", BD)
        external = spark_task(
            "conform_custodian", "spark_jobs.conform.recon_external", "--date", BD
        )
        pb_conform = EmptyOperator(task_id="conform_pb_alpha")  # hand-built (decision #30)
        trades_bronze >> trades

    corp_actions = spark_task(
        "apply_corporate_actions",
        "spark_jobs.engines.run_engines",
        "--date",
        BD,
        "--step",
        "corp_actions",
    )

    with TaskGroup("build_books") as build_books:
        steps = [
            spark_task(step, "spark_jobs.engines.run_engines", "--date", BD, "--step", step)
            for step in ("lots", "pricing", "accruals", "journal")
        ]
        for a, b in zip(steps, steps[1:], strict=False):
            a >> b

    with TaskGroup("reconcile") as reconcile:
        recon = spark_task("recon", "spark_jobs.engines.recon.run_recon", "--date", BD)
        ibor = spark_task("ibor_abor_check", "spark_jobs.ibor.ibor_abor_check", "--date", BD)
        facts = spark_task("fact_break", "spark_jobs.marts.fact_break", "--date", BD)
        recon >> facts

    with TaskGroup("ml_scoring") as ml_scoring:  # Phase 08 models; a degraded score never fails
        score_prices = EmptyOperator(task_id="score_price_anomalies")
        score_breaks = EmptyOperator(task_id="score_breaks")

    gate_2 = EmptyOperator(task_id="gate_2_books", retries=0)  # run_gate("GATE_2"): session 2

    with TaskGroup("nav_and_attribution") as nav_and_attribution:
        nav = spark_task("nav", "spark_jobs.engines.run_engines", "--date", BD, "--step", "nav")
        attribution = spark_task(
            "attribution", "spark_jobs.engines.run_engines", "--date", BD, "--step", "attribution"
        )
        ops_mart = spark_task(
            "ops_mart", "spark_jobs.engines.run_engines", "--date", BD, "--step", "ops_mart"
        )
        nav >> attribution >> ops_mart

    refresh_risk_mart = EmptyOperator(task_id="refresh_risk_mart")  # Phase 07
    nav_review_agent = EmptyOperator(task_id="nav_review_agent")  # Phase 10; never blocks NAV

    await_signoff = JobSensor(
        task_id="await_signoff",
        module="spark_jobs.ops.status",
        args=["nav-signed-off", "--date", BD],
        cutoff=time(21, 0),
        outlets=[NAV_SIGNED_OFF],
    )

    wait_for_inputs >> land_broker_files >> gate_1 >> conform >> corp_actions >> build_books
    build_books >> [reconcile, score_prices]
    reconcile >> score_breaks
    [reconcile, ml_scoring] >> gate_2 >> nav_and_attribution
    nav_and_attribution >> [refresh_risk_mart, nav_review_agent, await_signoff]

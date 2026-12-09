"""eod_close: the daily close, 13 nodes, 2 quality gates, 1 human sign-off (blueprint §7.2-7.3;
P06 deep dive §2). Airflow only orchestrates: every task runs a job from pipelines/spark_jobs.

    ingest       1 wait_for_inputs -> 2 land_broker_files -> 3 GATE 1
    build books  4 conform -> 5 apply_corporate_actions -> 6 build_books
    check        7 reconcile, 8 ml_scoring -> 9 GATE 2
    publish      10 nav_and_attribution -> 11 refresh_risk_mart, 12 nav_review_agent,
                 13 await_signoff (emits the NAV_SIGNED_OFF asset)

Gates 3 and 9, the NAV residual check and the PUBLISH contract check run spark_jobs.quality.gate
(P06 session 2): never retried, a block exits 2. Every task's failure opens an incident.
Placeholders (EmptyOperator): the PB-ALPHA loader/conform (hand-built, decision #30). The NAV
review agent (P10) is non-blocking: a sibling of sign-off whose failure only skips it.
"""

from datetime import time, timedelta

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.sdk import DAG, BaseOperator, TaskGroup
from common.business_date import FUND_TZ, business_date, resolve_business_date
from common.callbacks import incident_on_failure
from common.datasets import NAV_SIGNED_OFF
from common.sensors import CutoffSFTPSensor, JobSensor
from common.spark_task import BD, JobOperator, spark_task

VENDOR_SOURCES = "yfinance.us_eod,nse.bhavcopy,fred.usdinr"
D8 = "{{ business_date(dag_run) | replace('-', '') }}"


def gate(task_id: str, name: str) -> BaseOperator:
    """A quality gate (checks.yaml): a data failure is final, so no retries."""
    return spark_task(task_id, "spark_jobs.quality.gate", "--gate", name, "--date", BD, retries=0)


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
    default_args={"owner": "tessera", "on_failure_callback": incident_on_failure},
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

    gate_1 = gate("gate_1_inputs", "GATE_1")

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

    # Phase 08: advisory models. Each scoring job fails SOFT (SEV2 incident, exit 0), so a model
    # never holds up gate 2; prices and credit run beside recon, breaks after it (P08 §12).
    with TaskGroup("ml_scoring") as ml_scoring:
        features = spark_task(
            "build_ml_features", "spark_jobs.ml_features.build_features", "--date", BD
        )
        score_prices = spark_task(
            "score_price_anomalies", "spark_jobs.ml_score.score", "--what", "prices", "--date", BD
        )
        score_breaks = spark_task(
            "score_breaks", "spark_jobs.ml_score.score", "--what", "breaks", "--date", BD
        )
        score_credit = spark_task(
            "score_credit", "spark_jobs.ml_score.score", "--what", "credit", "--date", BD
        )
        # Non-blocking (P08 §11): runs once the scores exist, whatever happened to them.
        monitoring = spark_task(
            "ml_monitoring", "spark_jobs.ml_score.monitor", "--date", BD, trigger_rule="all_done"
        )
        # P09: the day's features go online for the model server (ADR 0019: Feast in its own venv)
        feast_export = spark_task(
            "feast_export", "spark_jobs.ml_features.export_feast", "--date", BD
        )
        feast_materialize = spark_task(
            "feast_materialize", "spark_jobs.ml_features.feast_materialize", "--date", BD
        )
        features >> feast_export >> feast_materialize
        features >> [score_prices, score_credit]
        features >> score_breaks
        [score_prices, score_breaks, score_credit] >> monitoring

    # P10 steps 21-22: proposals for the day's breaks, each paused for an analyst. A leaf, like
    # the NAV review: gate 2 never waits for it, and a failure only skips it (exit 4).
    investigate_breaks = JobOperator(
        task_id="investigate_breaks",
        module="tessera_agents.break_investigation_job",
        args=["--date", BD],
        skip_exit_code=4,
        retries=0,
        pool="default_pool",
        execution_timeout=timedelta(minutes=20),
        trigger_rule="all_done",  # no scores: recon's rule hints still give hypotheses
    )

    gate_2 = gate("gate_2_books", "GATE_2")

    with TaskGroup("nav_and_attribution") as nav_and_attribution:
        nav = spark_task("nav", "spark_jobs.engines.run_engines", "--date", BD, "--step", "nav")
        attribution = spark_task(
            "attribution", "spark_jobs.engines.run_engines", "--date", BD, "--step", "attribution"
        )
        ops_mart = spark_task(
            "ops_mart", "spark_jobs.engines.run_engines", "--date", BD, "--step", "ops_mart"
        )
        residual = gate("nav_residual", "NAV_RESIDUAL")
        publish = gate("publish_gate", "PUBLISH")
        nav >> attribution >> residual >> ops_mart >> publish

    # Node 11 (P07): a sibling of sign-off, never upstream of it; a failure is a SEV2 incident.
    with TaskGroup("refresh_risk_mart") as refresh_risk_mart:
        risk_mart = spark_task("build_risk_mart", "spark_jobs.marts.build_risk_mart", "--date", BD)
        risk_daily = spark_task("risk_daily", "spark_jobs.marts.risk_daily", "--date", BD)
        risk_mart >> risk_daily
    # P10 step 19: the memo for the console. Never blocks NAV (Tech Doc 18.3): any failure exits 4
    # = skipped, and sign-off goes ahead with "no memo"; the run is in agent.runs either way.
    nav_review_agent = JobOperator(
        task_id="nav_review_agent",
        module="tessera_agents.nav_review_job",
        args=["--date", BD],
        skip_exit_code=4,
        retries=0,  # model calls cost money; a rerun is a human's choice
        pool="default_pool",  # not a Spark job
        execution_timeout=timedelta(minutes=10),
    )

    await_signoff = JobSensor(
        task_id="await_signoff",
        module="spark_jobs.ops.status",
        args=["nav-signed-off", "--date", BD],
        cutoff=time(21, 0),
        outlets=[NAV_SIGNED_OFF],
    )

    wait_for_inputs >> land_broker_files >> gate_1 >> conform >> corp_actions >> build_books
    build_books >> [reconcile, features]
    reconcile >> score_breaks
    score_breaks >> investigate_breaks  # the classifier's top-2 hypotheses exist by then
    # Not `ml_scoring >> gate_2`: monitoring is a leaf of that group and must not hold up gate 2.
    [reconcile, score_prices, score_breaks, score_credit] >> gate_2 >> nav_and_attribution
    nav_and_attribution >> [refresh_risk_mart, nav_review_agent, await_signoff]

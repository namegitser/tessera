"""P06 step 1: the eod_close DAG's shape (blueprint §7.2-7.3; P06 deep dive §2)."""

from pathlib import Path

import pytest
from airflow.dag_processing.dagbag import DagBag

DAGS = Path(__file__).resolve().parents[2] / "pipelines" / "dags"
NODES = [
    "wait_for_inputs",
    "land_broker_files",
    "gate_1_inputs",
    "conform",
    "apply_corporate_actions",
    "build_books",
    "reconcile",
    "ml_scoring",
    "investigate_breaks",  # P10: a leaf after scoring, outside the 13-node blueprint path
    "gate_2_books",
    "nav_and_attribution",
    "refresh_risk_mart",
    "nav_review_agent",
    "await_signoff",
]
EDGES = {  # node -> its upstream nodes (the mermaid graph; dotted memo/breaks edges excluded)
    "land_broker_files": {"wait_for_inputs"},
    "gate_1_inputs": {"land_broker_files"},
    "conform": {"gate_1_inputs"},
    "apply_corporate_actions": {"conform"},
    "build_books": {"apply_corporate_actions"},
    "reconcile": {"build_books"},
    "ml_scoring": {"build_books", "reconcile"},
    "gate_2_books": {"reconcile", "ml_scoring"},
    "nav_and_attribution": {"gate_2_books"},
    "refresh_risk_mart": {"nav_and_attribution"},
    "nav_review_agent": {"nav_and_attribution"},
    "investigate_breaks": {"ml_scoring"},
    "await_signoff": {"nav_and_attribution"},
}


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    return DagBag(dag_folder=str(DAGS))  # examples are off via AIRFLOW__CORE__LOAD_EXAMPLES


def test_dag_imports_without_errors(dagbag: DagBag) -> None:
    assert dagbag.import_errors == {}
    assert "eod_close" in dagbag.dag_ids


def _node(task_id: str) -> str:
    return task_id.split(".", 1)[0]  # a task group's children are "<group>.<task>"


def test_eod_close_structure(dagbag: DagBag) -> None:
    dag = dagbag.dags["eod_close"]
    assert list(dag.task_group.children) == NODES  # 13 blueprint nodes + the break agent, in order
    upstream: dict[str, set[str]] = {n: set() for n in NODES}
    for t in dag.tasks:
        upstream[_node(t.task_id)] |= {_node(u) for u in t.upstream_task_ids} - {_node(t.task_id)}
    assert {n: u for n, u in upstream.items() if u} == EDGES
    signoff = dag.get_task("await_signoff")
    assert signoff.downstream_task_ids == set()  # sign-off is last
    assert [a.uri for a in signoff.outlets] == ["iceberg://tessera/accounting/nav/signed_off"]


def test_schedule_and_concurrency(dagbag: DagBag) -> None:
    dag = dagbag.dags["eod_close"]
    # Airflow 3: logical date = trigger time (business_date.py relies on it), 18:30 fund time.
    # (The Task SDK has its own CronTriggerTimetable class, so compare by name.)
    assert type(dag.timetable).__name__ == "CronTriggerTimetable"
    assert repr(dag.timetable).startswith(
        "CronTriggerTimetable(expression='30 18 * * 1-5', timezone=Timezone('Asia/Kolkata')"
    )
    assert dag.max_active_runs == 1  # positions roll forward: dates run one after another
    assert dag.catchup is False


GATES = {  # task -> the gate it runs (P06 step 11)
    "gate_1_inputs": "GATE_1",
    "gate_2_books": "GATE_2",
    "nav_and_attribution.nav_residual": "NAV_RESIDUAL",
    "nav_and_attribution.publish_gate": "PUBLISH",
}


def test_dq_tasks_have_zero_retries(dagbag: DagBag) -> None:
    dag = dagbag.dags["eod_close"]
    for task_id in GATES:
        assert dag.get_task(task_id).retries == 0


def test_gates_run_the_gate_job(dagbag: DagBag) -> None:
    from common.spark_task import JobOperator

    dag = dagbag.dags["eod_close"]
    for task_id, gate in GATES.items():
        task = dag.get_task(task_id)
        assert isinstance(task, JobOperator) and task.module == "spark_jobs.quality.gate"
        assert task.args[task.args.index("--gate") + 1] == gate


def test_residual_after_attribution_and_publish_gate_before_signoff(dagbag: DagBag) -> None:
    dag = dagbag.dags["eod_close"]
    assert (
        "nav_and_attribution.attribution"
        in dag.get_task("nav_and_attribution.nav_residual").upstream_task_ids
    )
    publish = dag.get_task("nav_and_attribution.publish_gate")
    assert "nav_and_attribution.ops_mart" in publish.upstream_task_ids
    assert "await_signoff" in publish.downstream_task_ids


def test_every_task_reports_failures_as_incidents(dagbag: DagBag) -> None:
    from common.callbacks import incident_on_failure

    for task in dagbag.dags["eod_close"].tasks:
        callbacks = task.on_failure_callback
        listed = callbacks if isinstance(callbacks, list) else [callbacks]
        assert incident_on_failure in listed, task.task_id


def test_spark_tasks_use_spark_pool(dagbag: DagBag) -> None:
    from common.spark_task import JobOperator

    agents = {"nav_review_agent", "investigate_breaks"}  # agent tasks: own pool, no retries
    jobs = [
        t
        for t in dagbag.dags["eod_close"].tasks
        if isinstance(t, JobOperator) and t.task_id not in agents
    ]
    assert len(jobs) >= 8
    assert {t.pool for t in jobs} == {"spark"}
    work = [t for t in jobs if t.task_id not in GATES]  # gates never retry (data failures)
    assert all(t.retries == 3 and t.retry_exponential_backoff for t in work)


def test_sensors_reschedule(dagbag: DagBag) -> None:
    from airflow.sdk.bases.sensor import BaseSensorOperator

    sensors = [t for t in dagbag.dags["eod_close"].tasks if isinstance(t, BaseSensorOperator)]
    assert sensors and all(s.mode == "reschedule" for s in sensors)


def test_incident_relay_runs_often_outside_the_spark_pool(dagbag: DagBag) -> None:
    dag = dagbag.dags["ops_incident_relay"]
    (task,) = dag.tasks
    assert task.module == "spark_jobs.ops.incident_relay" and task.args == ["--once"]
    assert task.pool == "default_pool" and dag.max_active_runs == 1


def test_refresh_risk_mart_runs_the_risk_jobs_and_never_blocks_signoff(dagbag: DagBag) -> None:
    """P07 step 13: build_risk_mart → risk_daily, a sibling of sign-off (no edge into it)."""
    dag = dagbag.dags["eod_close"]
    mart = dag.get_task("refresh_risk_mart.build_risk_mart")
    risk = dag.get_task("refresh_risk_mart.risk_daily")
    assert (mart.module, risk.module) == (
        "spark_jobs.marts.build_risk_mart",
        "spark_jobs.marts.risk_daily",
    )
    assert risk.upstream_task_ids == {"refresh_risk_mart.build_risk_mart"}
    assert risk.downstream_task_ids == set()
    signoff_upstream = dag.get_task("await_signoff").upstream_task_ids
    assert not any(t.startswith("refresh_risk_mart") for t in signoff_upstream)


def test_ml_scoring_order_inside_the_group(dagbag: DagBag) -> None:
    """P08 §12: breaks are scored after recon wrote them (and fact_break exists to MERGE into);
    prices and credit only need the features, so they run beside recon."""
    dag = dagbag.dags["eod_close"]
    up = {t.task_id: t.upstream_task_ids for t in dag.tasks}
    assert {"reconcile.fact_break", "ml_scoring.build_ml_features"} <= up["ml_scoring.score_breaks"]
    for task in ("ml_scoring.score_price_anomalies", "ml_scoring.score_credit"):
        assert up[task] == {"ml_scoring.build_ml_features"}
    assert up["ml_scoring.build_ml_features"] == {"build_books.journal"}
    assert up["ml_scoring.ml_monitoring"] == {
        "ml_scoring.score_price_anomalies",
        "ml_scoring.score_breaks",
        "ml_scoring.score_credit",
    }
    assert "ml_scoring.ml_monitoring" not in up["gate_2_books"]  # never holds up the close
    assert dag.get_task("ml_scoring.ml_monitoring").trigger_rule == "all_done"
    # P09 step 10: features are materialised online after they are exported
    assert up["ml_scoring.feast_materialize"] == {"ml_scoring.feast_export"}
    assert up["ml_scoring.feast_export"] == {"ml_scoring.build_ml_features"}


def test_nav_review_agent_never_blocks_nav(dagbag: DagBag) -> None:
    """P10 step 19: a failed review is SKIPPED (exit 4) and nothing waits for it."""
    task = dagbag.dags["eod_close"].get_task("nav_review_agent")
    assert task.module == "tessera_agents.nav_review_job" and task.skip_exit_code == 4
    assert task.retries == 0 and task.execution_timeout is not None
    assert task.downstream_task_ids == set()  # sign-off does not depend on the memo


def test_break_agent_never_blocks_the_close(dagbag: DagBag) -> None:
    """P10 steps 21-22: proposals only; gate 2 and NAV never wait for them."""
    task = dagbag.dags["eod_close"].get_task("investigate_breaks")
    assert task.module == "tessera_agents.break_investigation_job" and task.skip_exit_code == 4
    assert task.retries == 0 and task.trigger_rule == "all_done"
    assert task.downstream_task_ids == set()

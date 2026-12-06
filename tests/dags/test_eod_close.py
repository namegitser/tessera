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
    assert list(dag.task_group.children) == NODES  # 13 nodes, in order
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


def test_dq_tasks_have_zero_retries(dagbag: DagBag) -> None:
    dag = dagbag.dags["eod_close"]
    for task_id in ("gate_1_inputs", "gate_2_books"):
        assert dag.get_task(task_id).retries == 0


def test_spark_tasks_use_spark_pool(dagbag: DagBag) -> None:
    from common.spark_task import JobOperator

    jobs = [t for t in dagbag.dags["eod_close"].tasks if isinstance(t, JobOperator)]
    assert len(jobs) >= 8
    assert {t.pool for t in jobs} == {"spark"}
    assert all(t.retries == 3 and t.retry_exponential_backoff for t in jobs)


def test_sensors_reschedule(dagbag: DagBag) -> None:
    from airflow.sdk.bases.sensor import BaseSensorOperator

    sensors = [t for t in dagbag.dags["eod_close"].tasks if isinstance(t, BaseSensorOperator)]
    assert sensors and all(s.mode == "reschedule" for s in sensors)

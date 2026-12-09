"""P10 step 20: the console's sign-off reaches the books through one small DAG."""

from pathlib import Path

from airflow.dag_processing.dagbag import DagBag

DAGS = Path(__file__).resolve().parents[2] / "pipelines" / "dags"


def test_nav_signoff_apply_shape() -> None:
    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}
    dag = bag.dags["nav_signoff_apply"]
    assert type(dag.timetable).__name__ == "NullTimetable"  # API-triggered only
    assert dag.max_active_runs == 1
    apply, mart = dag.get_task("apply_signoff"), dag.get_task("refresh_fact_nav_daily")
    assert apply.downstream_task_ids == {"refresh_fact_nav_daily"}
    assert "APPLY" in apply.args and "{{ params.checker }}" in apply.args
    assert mart.args[-2:] == ["--step", "ops_mart"]
    invalidate = dag.get_task("invalidate_answers")
    assert invalidate.upstream_task_ids == {"refresh_fact_nav_daily"}
    assert "NAV_SIGNED_OFF" in invalidate.args
    for user in ("maker", "checker"):  # user ids reach SQL in the job: the param pattern + USER_ID
        assert dag.params.get_param(user).schema["pattern"] == r"^[A-Za-z0-9._-]{1,64}$"

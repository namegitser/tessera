"""P08 step 18: the weekly ml_training DAG."""

from pathlib import Path

from airflow.dag_processing.dagbag import DagBag

DAGS = Path(__file__).resolve().parents[2] / "pipelines" / "dags"


def test_ml_training_runs_weekly_after_maintenance() -> None:
    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}
    dag = bag.dags["ml_training"]
    assert dag.schedule == "0 4 * * 0"  # Sunday 04:00, maintenance is Sunday 02:00
    up = {t.task_id: t.upstream_task_ids for t in dag.tasks}
    assert up == {"train_models": set(), "model_cards": {"train_models"}}
    assert dag.default_args["on_failure_callback"].__name__ == "incident_on_failure"

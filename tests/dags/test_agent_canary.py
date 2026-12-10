"""P13 §10: the daily agent canary DAG."""

from pathlib import Path

from airflow.dag_processing.dagbag import DagBag

DAGS = Path(__file__).resolve().parents[2] / "pipelines" / "dags"


def test_agent_canary_runs_on_business_mornings_and_raises_incidents() -> None:
    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}
    dag = bag.dags["agent_canary"]
    assert dag.schedule == "0 6 * * 1-5"
    assert [t.task_id for t in dag.tasks] == ["canary"]
    assert dag.default_args["on_failure_callback"].__name__ == "incident_on_failure"

"""P10 step 25: the backfill DAG is manual, one at a time, rate-limited, never retried."""

from pathlib import Path

from airflow.dag_processing.dagbag import DagBag

DAGS = Path(__file__).resolve().parents[2] / "pipelines" / "dags"


def test_backfill_dag_shape() -> None:
    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}
    dag = bag.dags["doc_extraction_backfill"]
    assert type(dag.timetable).__name__ == "NullTimetable" and dag.max_active_runs == 1
    (task,) = dag.tasks
    assert task.module == "tessera_agents.extraction_backfill"
    assert task.pool == "llm" and task.retries == 0
    assert dag.params.get_param("mode").schema["enum"] == ["SHADOW", "APPLY"]

"""P06 steps 17-20: vendor ingestion, client publication, restatement and maintenance DAGs."""

from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pendulum
import pytest
from airflow.dag_processing.dagbag import DagBag

DAGS = Path(__file__).resolve().parents[2] / "pipelines" / "dags"


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    return DagBag(dag_folder=str(DAGS))


def test_all_dags_import(dagbag: DagBag) -> None:
    assert dagbag.import_errors == {}
    assert {"ingest_vendor_us", "ingest_vendor_in", "client_share_publish", "restatement",
            "lakehouse_maintenance"} <= set(dagbag.dag_ids)  # fmt: skip


def test_vendor_dags_run_after_their_market_closes(dagbag: DagBag) -> None:
    us, india = dagbag.dags["ingest_vendor_us"], dagbag.dags["ingest_vendor_in"]
    assert repr(us.timetable).startswith(
        "CronTriggerTimetable(expression='0 17 * * 1-5', timezone=Timezone('America/New_York')"
    )
    assert repr(india.timetable).startswith(
        "CronTriggerTimetable(expression='30 16 * * 1-5', timezone=Timezone('Asia/Kolkata')"
    )


def test_us_business_date_is_read_in_new_york() -> None:
    """17:00 New York on Monday is 02:30/03:30 IST on Tuesday: the US file is still Monday's."""
    from common.business_date import resolve_business_date

    trigger = pendulum.datetime(2026, 3, 16, 17, 0, tz="America/New_York").in_timezone("UTC")
    run = SimpleNamespace(conf={}, logical_date=trigger, run_after=None)
    assert resolve_business_date(run, "America/New_York") == date(2026, 3, 16)
    assert resolve_business_date(run) == date(2026, 3, 17)  # fund time would be wrong here


def test_vendor_dag_fetches_then_loads_each_source(dagbag: DagBag) -> None:
    dag = dagbag.dags["ingest_vendor_in"]
    fetch = dag.get_task("nse_bhavcopy.fetch")
    load = dag.get_task("nse_bhavcopy.load_bronze")
    assert load.task_id in fetch.downstream_task_ids
    assert fetch.module == "extractors.run" and fetch.pool == "default_pool"
    assert load.module == "spark_jobs.ingest.load_bronze" and load.pool == "spark"
    assert [a.uri for a in load.outlets] == ["iceberg://tessera/bronze/vendor_prices_in"]


def test_client_share_publish_waits_for_the_signed_off_asset(dagbag: DagBag) -> None:
    dag = dagbag.dags["client_share_publish"]
    assets = [a.uri for a in dag.timetable.asset_condition.objects]
    assert assets == ["iceberg://tessera/accounting/nav/signed_off"]


def test_restatement_is_triggered_and_sequential(dagbag: DagBag) -> None:
    dag = dagbag.dags["restatement"]
    assert type(dag.timetable).__name__ == "NullTimetable" and dag.max_active_runs == 1
    claim, restate, finish = (dag.get_task(t) for t in ("claim", "restate", "finish"))
    assert restate.task_id in claim.downstream_task_ids
    assert finish.task_id in restate.downstream_task_ids
    assert restate.pool == "spark"
    invalidate = dag.get_task("invalidate_answers")  # P13 §5: cached answers die with the data
    assert invalidate.upstream_task_ids == {"restate"} and "NAV_RESTATED" in invalidate.args


def test_maintenance_runs_weekly_one_table_at_a_time(dagbag: DagBag) -> None:
    dag = dagbag.dags["lakehouse_maintenance"]
    assert repr(dag.timetable).startswith("CronTriggerTimetable(expression='0 2 * * 0'")
    tasks = dag.tasks
    assert len(tasks) >= 40 and {t.pool for t in tasks} == {"maintenance"}
    assert all(len(t.upstream_task_ids) <= 1 for t in tasks)  # a chain, never fan-out
    assert (
        dag.get_task("trading_positions_intraday").args[-1] == "tessera.trading.positions_intraday"
    )

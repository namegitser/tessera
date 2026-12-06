"""P06 step 4: business-date resolution and the job operator's failure classes."""

from datetime import date
from types import SimpleNamespace

import pendulum
import pytest
from airflow.exceptions import AirflowException, AirflowFailException
from common.business_date import resolve_business_date
from common.spark_task import JobOperator

IST = pendulum.timezone("Asia/Kolkata")


def run(conf: dict[str, str] | None = None, logical=None, run_after=None) -> SimpleNamespace:  # type: ignore[no-untyped-def]
    return SimpleNamespace(conf=conf, logical_date=logical, run_after=run_after)


def test_business_date_monday_run_is_monday() -> None:
    # Airflow 3 cron schedules use CronTriggerTimetable: logical date = the trigger time.
    monday_1830 = pendulum.datetime(2026, 3, 16, 18, 30, tz=IST).in_timezone("UTC")
    assert resolve_business_date(run(logical=monday_1830)) == date(2026, 3, 16)


def test_late_utc_still_resolves_in_fund_time() -> None:
    # 23:30 IST on Monday is 18:00 UTC Monday; 01:00 IST Tuesday is 19:30 UTC Monday.
    assert resolve_business_date(
        run(logical=pendulum.datetime(2026, 3, 16, 19, 30, tz="UTC"))
    ) == date(2026, 3, 17)


def test_conf_override_wins_and_manual_runs_use_run_after() -> None:
    assert resolve_business_date(
        run({"business_date": "2026-03-16"}, logical=pendulum.now("UTC"))
    ) == date(2026, 3, 16)
    after = pendulum.datetime(2026, 3, 18, 10, 0, tz=IST)
    assert resolve_business_date(run(None, logical=None, run_after=after)) == date(2026, 3, 18)


def test_exit_code_2_is_a_data_failure_that_never_retries() -> None:
    op = JobOperator(task_id="t", module="x", python="python3")
    with pytest.raises(AirflowFailException):
        op._check(2, "gate failed")
    with pytest.raises(AirflowException) as transient:
        op._check(1, "boom")
    assert not isinstance(transient.value, AirflowFailException)
    op._check(0, "")  # success


def test_job_command_carries_the_business_date() -> None:
    op = JobOperator(
        task_id="t", module="spark_jobs.conform.run", args=["--date", "{{ bd }}"], python="py"
    )
    assert op.command(["--date", "2026-03-16"]) == [
        "py",
        "-m",
        "spark_jobs.conform.run",
        "--date",
        "2026-03-16",
    ]


def test_cutoff_applies_to_live_runs_but_not_replays() -> None:
    from datetime import time

    from common.sensors import cutoff_passed

    past = run({"business_date": "2026-03-16"})
    assert cutoff_passed({"dag_run": past}, time(21, 0)) is not None  # long gone: fail hard
    replay = run({"business_date": "2026-03-16", "replay": True})
    assert cutoff_passed({"dag_run": replay}, time(21, 0)) is None
    future = run({"business_date": "2099-01-02"})
    assert cutoff_passed({"dag_run": future}, time(21, 0)) is None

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


def test_drill_cutoff_wins_over_replay() -> None:
    """P06 step 14: conf cutoff_at sets the cut-off instant, even on a replay."""
    from datetime import time

    from common.sensors import cutoff_passed

    passed = run({"business_date": "2026-03-16", "replay": True, "cutoff_at": "2026-01-01T00:00Z"})
    assert cutoff_passed({"dag_run": passed}, time(21, 0)) is not None
    later = run({"business_date": "2026-03-16", "cutoff_at": "2099-01-01T00:00Z"})
    assert cutoff_passed({"dag_run": later}, time(21, 0)) is None


class _TI:
    dag_id, task_id, run_id, try_number = "eod_close", "gate_1_inputs", "manual__x", 2


def test_job_gets_the_task_identity() -> None:
    from common.spark_task import task_env

    assert task_env({"ti": _TI()}) == {
        "TESSERA_DAG_ID": "eod_close",
        "TESSERA_TASK_ID": "gate_1_inputs",
        "TESSERA_RUN_ID": "manual__x",
        "TESSERA_TRY_NUMBER": "2",
    }


def test_failure_callback_severity_and_gate_exception() -> None:
    from common.callbacks import incident_command
    from common.sensors import JobSensor

    dag_run = run({"business_date": "2026-03-16"})
    sensor = JobSensor(task_id="s", module="spark_jobs.ops.status")
    cmd = incident_command({"task": sensor, "ti": _TI(), "dag_run": dag_run, "exception": None})
    assert cmd is not None and cmd[cmd.index("--severity") + 1] == "SEV2"
    assert cmd[cmd.index("--date") + 1] == "2026-03-16"

    gate = JobOperator(task_id="g", module="spark_jobs.quality.gate", retries=0)
    blocked = {"task": gate, "ti": _TI(), "dag_run": dag_run, "exception": AirflowFailException()}
    assert incident_command(blocked) is None  # the gate already opened one incident per check
    crashed = blocked | {"exception": AirflowException("exit 1")}
    cmd = incident_command(crashed)
    assert cmd is not None and cmd[cmd.index("--severity") + 1] == "SEV1"


class _RiskTI(_TI):
    task_id = "refresh_risk_mart.risk_daily"


def test_risk_failure_is_sev2() -> None:
    """P07 step 13 / Tech Doc 18.3: a risk failure never puts the NAV at risk, so it is SEV2."""
    from common.callbacks import incident_command

    job = JobOperator(task_id="risk_daily", module="spark_jobs.marts.risk_daily")
    ctx = {"task": job, "ti": _RiskTI(), "dag_run": run({"business_date": "2026-03-16"}),
           "exception": AirflowException("exit 1")}  # fmt: skip
    cmd = incident_command(ctx)
    assert cmd is not None and cmd[cmd.index("--severity") + 1] == "SEV2"


class _ScoreTI(_TI):
    task_id = "ml_scoring.build_ml_features"


def test_ml_scoring_failure_is_sev2() -> None:
    """P08 §12: scoring is advisory. A crash of a task in the group (e.g. the feature build) is
    SEV2; the scoring jobs themselves fail soft and raise their own SEV2."""
    from common.callbacks import incident_command

    job = JobOperator(task_id="build_ml_features", module="spark_jobs.ml_features.build_features")
    ctx = {"task": job, "ti": _ScoreTI(), "dag_run": run({"business_date": "2026-03-16"}),
           "exception": AirflowException("exit 1")}  # fmt: skip
    cmd = incident_command(ctx)
    assert cmd is not None and cmd[cmd.index("--severity") + 1] == "SEV2"

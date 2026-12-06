"""Sensors that wait in RESCHEDULE mode and fail hard at a business cut-off (P06 deep dive §3).

Reschedule mode frees the worker slot between pokes. In reschedule mode `timeout` counts from
the FIRST poke, so a late DAG start would move a fixed timeout; the cut-off is therefore computed
from the business date (21:00 fund time), and passing it raises AirflowFailException (no retry).
"""

import subprocess
from collections.abc import Sequence
from datetime import time, timedelta
from typing import Any

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.providers.sftp.sensors.sftp import SFTPSensor
from airflow.sdk.bases.sensor import BaseSensorOperator

from common.business_date import FUND_TZ, resolve_business_date
from common.spark_task import job_env, job_home, job_python


def cutoff_passed(context: Any, cutoff: time) -> pendulum.DateTime | None:
    """The cut-off instant if it has passed for this run's business date, else None. A replay of
    history (conf {"replay": true}: backfills, `airflow dags test` of a past date) never hits a
    wall-clock cut-off that passed long ago; it only waits for the data. A drill sets the instant
    itself (conf {"cutoff_at": "<ISO 8601>"}, P06 step 14), which wins over both."""
    conf = context["dag_run"].conf or {}
    if conf.get("cutoff_at"):
        at = pendulum.parse(conf["cutoff_at"])
    elif conf.get("replay"):
        return None
    else:
        bd = resolve_business_date(context["dag_run"])
        at = pendulum.datetime(bd.year, bd.month, bd.day, cutoff.hour, cutoff.minute, tz=FUND_TZ)
    return at if pendulum.now(FUND_TZ) > at else None


class CutoffSFTPSensor(SFTPSensor):
    """Waits for a counterparty's .done marker (written LAST by the sender)."""

    def __init__(self, *, cutoff: time = time(21, 0), **kwargs: Any) -> None:
        kwargs.setdefault("mode", "reschedule")
        kwargs.setdefault("poke_interval", 60)
        super().__init__(**kwargs)
        self.cutoff = cutoff

    def poke(self, context: Any) -> Any:
        if at := cutoff_passed(context, self.cutoff):
            raise AirflowFailException(f"{self.path} missing at the cut-off ({at})")
        return super().poke(context)


class JobSensor(BaseSensorOperator):
    """Pokes by running a job module: exit 0 = condition met, 1 = not yet, anything else = error.
    Used where the condition lives in Iceberg (manifest loaded, NAV signed off)."""

    template_fields: Sequence[str] = ("args",)

    def __init__(
        self, *, module: str, args: Sequence[str] = (), cutoff: time | None = None, **kwargs: Any
    ) -> None:
        kwargs.setdefault("mode", "reschedule")
        kwargs.setdefault("poke_interval", timedelta(minutes=5).total_seconds())
        super().__init__(**kwargs)
        self.module, self.args, self.cutoff = module, list(args), cutoff

    def poke(self, context: Any) -> bool:
        if self.cutoff and (at := cutoff_passed(context, self.cutoff)):
            raise AirflowFailException(f"{self.task_id}: not met by the cut-off ({at})")
        result = subprocess.run(  # noqa: S603 (fixed interpreter and module)
            [job_python(), "-m", self.module, *self.args],
            capture_output=True,
            text=True,
            check=False,
            cwd=job_home(),
            env=job_env(),
        )
        self.log.info(result.stdout[-2000:])
        if result.returncode not in (0, 1):
            raise RuntimeError(f"{self.module} exit {result.returncode}: {result.stderr[-2000:]}")
        met = result.returncode == 0
        if met:  # tell asset consumers WHICH date: client_share_publish reads it (P06 step 18)
            bd = resolve_business_date(context["dag_run"]).isoformat()
            for asset in self.outlets:
                context["outlet_events"][asset].extra = {"business_date": bd}
        return met

"""Which business date a DAG run closes (P06 deep dive §1).

Airflow 3 cron schedules use CronTriggerTimetable: the logical date IS the trigger time, so the
Monday 18:30 IST run closes Monday (Airflow 2's interval timetable would have said Friday/`ds`).
Precedence: dag_run.conf["business_date"] (manual, backfill, restatement) > logical date >
run_after (a manual run may have no logical date), always read in the FUND time zone.
"""

from datetime import date
from typing import Any

import pendulum

FUND_TZ = pendulum.timezone("Asia/Kolkata")


def resolve_business_date(dag_run: Any, tz: str | None = None) -> date:
    """`tz` is the time zone the schedule is written in: the fund's by default; a market's for
    its vendor DAG (17:00 New York is already the next day in India)."""
    conf = dag_run.conf or {}
    if conf.get("business_date"):
        return date.fromisoformat(conf["business_date"])
    when = dag_run.logical_date or dag_run.run_after
    return pendulum.instance(when).in_timezone(tz or FUND_TZ).date()


def business_date(dag_run: Any, tz: str | None = None) -> str:
    """Jinja macro: `{{ business_date(dag_run) }}` (or with a market time zone) in templates."""
    return resolve_business_date(dag_run, tz).isoformat()

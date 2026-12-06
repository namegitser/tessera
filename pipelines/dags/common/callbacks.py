"""Failure callbacks: a task that fails for good opens an incident (P06 deep dive §11).

Severity (design addition consistent with blueprint §14.4): a sensor that hits its cut-off (a file
late, a sign-off missed) is SEV2, and so are node 11 and ML scoring (neither blocks the NAV, Tech
Doc 18.3); any other task on the close path is SEV1 (NAV at risk). The
incident is written by Tessera's incidents module in the job venv (Airflow's environment has no
Tessera code), with its outbox row, so it reaches ops.incidents.v1 like every other incident.

Gates are the exception: on a data failure (exit 2) the gate job has already opened one incident
per failed check, which says far more than "gate_1_inputs failed". A gate that CRASHES (no
incidents written) still gets the generic one.
"""

import subprocess
from typing import Any

from airflow.exceptions import AirflowFailException
from airflow.sdk.bases.sensor import BaseSensorOperator

from common.business_date import resolve_business_date
from common.spark_task import job_env, job_home, job_python

GATE_MODULE = "spark_jobs.quality.gate"
OFF_NAV_PATH_GROUPS = ("refresh_risk_mart.", "ml_scoring.")  # P07 node 11; P08 advisory models
UI = "http://localhost:8080"  # local api-server; MWAA would use its own web URL


def incident_command(context: Any) -> list[str] | None:
    """The command that records this failure, or None when the job already recorded it."""
    task, ti = context["task"], context["ti"]
    if getattr(task, "module", None) == GATE_MODULE and isinstance(
        context.get("exception"), AirflowFailException
    ):
        return None
    # SEV2 for sensors and for node 11: the risk mart never blocks the NAV (Tech Doc 18.3).
    off_nav_path = ti.task_id.startswith(OFF_NAV_PATH_GROUPS)
    severity = "SEV2" if isinstance(task, BaseSensorOperator) or off_nav_path else "SEV1"
    business_date = resolve_business_date(context["dag_run"]).isoformat()
    reason = str(context.get("exception") or "failed").splitlines()[0][:300]
    return [
        job_python(), "-m", "spark_jobs.common.incidents",
        "--date", business_date,
        "--check", f"task_failed:{ti.task_id}",
        "--severity", severity,
        "--summary", f"{ti.task_id} failed for {business_date}: {reason}",
        "--dag-id", ti.dag_id,
        "--task-id", ti.task_id,
        "--run-id", ti.run_id,
        "--details-url", f"{UI}/dags/{ti.dag_id}/runs/{ti.run_id}/tasks/{ti.task_id}",
    ]  # fmt: skip


def incident_on_failure(context: Any) -> None:
    """on_failure_callback. Never raises: a broken incident path must not hide the real failure."""
    cmd = incident_command(context)
    if cmd is None:
        return
    try:
        done = subprocess.run(  # noqa: S603 (fixed interpreter and module)
            cmd, capture_output=True, text=True, check=False, cwd=job_home(), env=job_env(),
            timeout=120,
        )  # fmt: skip
        print(done.stdout[-500:], done.stderr[-1000:])
    except Exception as e:  # noqa: BLE001
        print(f"could not record the incident: {e!r}")

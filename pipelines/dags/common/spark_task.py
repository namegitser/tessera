"""The thin-operator factory (P06 deep dive §5-6): Airflow orchestrates, it never computes.

Each task runs one job module from pipelines/ in its own process, in Tessera's own virtualenv
(not Airflow's: decision #27), with Spark in local mode. In AWS (TESSERA_RUNTIME=aws) the same
call becomes a Glue job run (Phase 14). Exit codes carry the failure class:
    0  success
    2  data failure (gate, residual, contract, published date): AirflowFailException, NO retry
    *  transient (network, throttling, lost executor): AirflowException, retried with backoff
"""

import os
import subprocess
from collections.abc import Sequence
from datetime import timedelta
from typing import Any

from airflow.exceptions import AirflowException, AirflowFailException, AirflowSkipException
from airflow.sdk import BaseOperator

BD = "{{ business_date(dag_run) }}"
DATA_FAILURE = 2


def job_home() -> str:
    return os.environ.get("TESSERA_HOME", "/opt/tessera")


def job_python() -> str:
    return os.environ.get("TESSERA_PYTHON", "/opt/tessera-venv/bin/python")


def job_env() -> dict[str, str]:
    """The job's environment: Airflow's, plus Tessera's modules on PYTHONPATH and Tessera's venv
    first on PATH (only for the job process, so Airflow never imports Tessera code). PYSPARK_PYTHON
    makes Spark's Python UDF workers start the venv's interpreter too: they are separate
    processes, and the system python3 lacks the jobs' packages (fastavro, ...)."""
    venv_bin = os.path.dirname(job_python())
    return {
        **os.environ,
        "PYTHONPATH": f"{job_home()}/pipelines",
        "PATH": f"{venv_bin}:{os.environ.get('PATH', '')}",
        "PYSPARK_PYTHON": job_python(),
    }


def task_env(context: Any) -> dict[str, str]:
    """The running task's identity for the job (meta.dq_results / job_runs / incidents columns):
    the job runs in its own process and venv and cannot read Airflow's context itself."""
    ti = context["ti"]
    return {
        "TESSERA_DAG_ID": ti.dag_id,
        "TESSERA_TASK_ID": ti.task_id,
        "TESSERA_RUN_ID": ti.run_id,
        "TESSERA_TRY_NUMBER": str(ti.try_number),
    }


class JobOperator(BaseOperator):
    template_fields: Sequence[str] = ("args",)
    ui_color = "#e8f0fe"

    def __init__(
        self,
        *,
        module: str,
        args: Sequence[str] = (),
        python: str | None = None,
        skip_exit_code: int | None = None,
        **kwargs: Any,
    ) -> None:
        kwargs.setdefault("pool", "spark")
        kwargs.setdefault("retries", 3)
        kwargs.setdefault("retry_delay", timedelta(minutes=1))
        kwargs.setdefault("retry_exponential_backoff", True)
        kwargs.setdefault("max_retry_delay", timedelta(minutes=10))
        super().__init__(**kwargs)
        self.module, self.args = module, list(args)
        self.python = python or job_python()
        self.skip_exit_code = skip_exit_code  # e.g. 3 = "the vendor published no file" (holiday)

    def command(self, args: Sequence[str]) -> list[str]:
        return [self.python, "-m", self.module, *args]

    def _check(self, code: int, tail: str) -> None:
        if code == 0:
            return
        if self.skip_exit_code is not None and code == self.skip_exit_code:
            raise AirflowSkipException(f"{self.module}: nothing to do (exit {code})\n{tail}")
        if code == DATA_FAILURE:
            raise AirflowFailException(f"{self.module}: data failure (no retry)\n{tail}")
        raise AirflowException(f"{self.module}: exit {code} (transient, will retry)\n{tail}")

    def execute(self, context: Any) -> None:
        cmd = self.command(self.args)
        self.log.info("running %s", " ".join(cmd))
        proc = subprocess.Popen(  # noqa: S603 (fixed interpreter and module, templated dates)
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            cwd=job_home(),
            env={**job_env(), **task_env(context)},
        )
        lines: list[str] = []
        assert proc.stdout is not None  # noqa: S101 (PIPE was requested)
        for line in proc.stdout:
            self.log.info(line.rstrip())
            lines = (lines + [line])[-40:]
        self._check(proc.wait(), "".join(lines))


def spark_task(task_id: str, module: str, *args: str, **kwargs: Any) -> BaseOperator:
    """One job as one task. `args` may contain BD (templated business date)."""
    if os.environ.get("TESSERA_RUNTIME") == "aws":  # pragma: no cover (Phase 14)
        from airflow.providers.amazon.aws.operators.glue import GlueJobOperator

        return GlueJobOperator(
            task_id=task_id,
            job_name=f"tessera-{module.rsplit('.', 1)[-1]}",
            script_args={"--args": " ".join(args)},
            pool="spark",
            **kwargs,
        )
    return JobOperator(task_id=task_id, module=module, args=args, **kwargs)

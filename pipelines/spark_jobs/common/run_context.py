"""Which Airflow task is running this job (P06 deep dive §9: dq_results and job_runs carry it).

The JobOperator passes the task's identity as environment variables, because the job runs in its
own process and virtualenv and cannot see Airflow's context. Outside Airflow (make, specs) they
are absent and the columns stay null.
"""

import os
from typing import Any


def airflow_ids() -> dict[str, Any]:
    """dag_id, task_id, run_id, try_number from TESSERA_* variables (None when not in Airflow)."""
    try_number = os.environ.get("TESSERA_TRY_NUMBER")
    return {
        "dag_id": os.environ.get("TESSERA_DAG_ID"),
        "task_id": os.environ.get("TESSERA_TASK_ID"),
        "run_id": os.environ.get("TESSERA_RUN_ID"),
        "try_number": int(try_number) if try_number else None,
    }

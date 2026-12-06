"""DAG specs run in the Airflow env only (`make dag-test`): Airflow never enters the shared uv.lock
(decision #27), so in the main test env these files are not even collected."""

import os
import sys
import tempfile
from pathlib import Path

try:
    import airflow  # noqa: F401
except ImportError:
    collect_ignore_glob = ["test_*.py"]
else:
    DAGS = Path(__file__).resolve().parents[2] / "pipelines" / "dags"
    sys.path.insert(0, str(DAGS))  # Airflow puts the dags folder on sys.path the same way
    os.environ.setdefault("AIRFLOW_HOME", tempfile.mkdtemp(prefix="airflow-home-"))
    os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")

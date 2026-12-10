"""ADR 0017 / P05 `fault_log_isolated`: only the simulators (which write the hidden fault log), the
catch-rate evaluator and the offline ML label builder (both read it as sim_eval) may mention it. A
platform job, model or agent that could see the answer key would make every detection metric
meaningless."""

import subprocess
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
ALLOWED = (
    "simulators/",
    "config/sim/",
    "tests/faults/",
    "tests/unit/test_fault_log_isolation.py",
    "docs/",
    "ml/features/tessera_features/labels.py",  # ADR 0017 amendment (P08): training labels only
)
# Who may import the label builder: the offline label job and the specs. Scoring code and DAGs may
# not, so a model can never be scored with the answer key in reach (P08 deep dive §2).
LABEL_IMPORTERS = (
    "pipelines/spark_jobs/ml_features/build_labels.py",
    "ml/features/tests/",
)


def test_only_simulators_and_the_evaluator_reference_the_fault_log() -> None:
    tracked = subprocess.run(  # noqa: S603
        ["git", "grep", "-l", "-i", "fault_log", "--", "."],  # noqa: S607
        cwd=REPO,
        capture_output=True,
        text=True,
        check=False,
    ).stdout.split()
    assert [f for f in tracked if not f.startswith(ALLOWED)] == []


def test_only_the_offline_label_job_imports_the_label_builder() -> None:
    importers = subprocess.run(  # noqa: S603
        ["git", "grep", "-l", "-E", r"tessera_features(\.labels| import .*labels)", "--", "*.py"],  # noqa: S607
        cwd=REPO,
        capture_output=True,
        text=True,
        check=False,
    ).stdout.split()
    assert [f for f in importers if not f.startswith(LABEL_IMPORTERS)] == []

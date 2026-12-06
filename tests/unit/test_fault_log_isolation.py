"""ADR 0017 / P05 `fault_log_isolated`: only the simulators (which write the hidden fault log) and
the catch-rate evaluator (which reads it as sim_eval) may mention it. A platform job, model or
agent that could see the answer key would make every detection metric meaningless."""

import subprocess
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
ALLOWED = (
    "simulators/",
    "config/sim/",
    "tests/faults/",
    "tests/unit/test_fault_log_isolation.py",
    "docs/",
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

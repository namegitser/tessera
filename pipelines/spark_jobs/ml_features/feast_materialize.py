"""eod_close task feast_materialize (P09 step 10; ADR 0019): offline features -> Redis.

    python -m spark_jobs.ml_features.feast_materialize --date 2026-03-17

Feast lives in its own venv (pandas < 3), so this job only calls that venv's `feast` binary with
the end of the window = k(D), the as_of_ts the day's feature rows carry. A non-zero exit fails the
task like any job; the feature rows are already exported by feast_export.
"""

import os
import subprocess
from datetime import date
from pathlib import Path

from tessera_core.knowledge import cutoff

REPO = Path(__file__).resolve().parents[3] / "ml" / "features" / "feast_repo"


def command(d: date) -> list[str]:
    end = cutoff(d).strftime("%Y-%m-%dT%H:%M:%S")
    return [
        os.environ.get("TESSERA_FEAST_BIN", "feast"),
        "-c",
        str(REPO),
        "materialize-incremental",
        end,
    ]


def main() -> None:  # pragma: no cover (needs the Feast venv and Redis)
    import argparse

    parser = argparse.ArgumentParser(description="materialise the day's features into Redis")
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    subprocess.run(command(args.date), check=True)  # noqa: S603 (fixed binary, our arguments)


if __name__ == "__main__":
    main()

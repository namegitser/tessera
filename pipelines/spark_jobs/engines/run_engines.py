"""Run the fund engines for one business date, in the fixed order of P03 §1.

    make engines DATE=2026-03-16                 # every step built so far, in order
    make engines DATE=2026-03-16 STEP=lots       # one step

Every step is a function of (business date d, knowledge cut-off k); k defaults to k(d) (ADR 0013).
Steps are added here as each session builds them.
"""

import argparse
from collections.abc import Callable
from datetime import date, datetime

from pyspark.sql import SparkSession

from spark_jobs.engines.run_accruals import run_accruals
from spark_jobs.engines.run_attribution import run_attribution
from spark_jobs.engines.run_corp_actions import run_corp_actions
from spark_jobs.engines.run_journal import run_journal
from spark_jobs.engines.run_lots_positions import run_lots_positions
from spark_jobs.engines.run_nav import run_nav
from spark_jobs.engines.run_pricing import run_pricing
from spark_jobs.marts.ops_mart import build_ops_mart
from spark_jobs.ops.status import refuse_if_published
from tessera_core.knowledge import cutoff

STEPS: dict[str, Callable[[SparkSession, date, datetime], object]] = {
    "corp_actions": run_corp_actions,  # first: it applies to the positions held into d
    "lots": run_lots_positions,
    "pricing": run_pricing,
    "accruals": run_accruals,
    "journal": run_journal,
    "nav": run_nav,
    "attribution": run_attribution,
    "ops_mart": build_ops_mart,
}


def main() -> None:
    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--step", choices=sorted(STEPS), help="run one step only")
    parser.add_argument("--cutoff", type=datetime.fromisoformat, help="k (default: k(date))")
    parser.add_argument("--run-mode", choices=["NORMAL", "RESTATEMENT"], default="NORMAL")
    args = parser.parse_args()
    k = args.cutoff or cutoff(args.date)
    spark = build_session(Settings(), "engines")
    spark.sparkContext.setLogLevel("WARN")
    refuse_if_published(spark, args.date, args.run_mode)  # exit 2: signed-off dates are restated
    for name, step in STEPS.items():
        if args.step in (None, name):
            print(f"{name}: {step(spark, args.date, k)}")


if __name__ == "__main__":
    main()

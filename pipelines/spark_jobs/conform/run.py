"""Conform one business date: security master -> reference.*, bronze -> market.* (P02 steps 7-8).

make conform DATE=2026-03-16
"""

import argparse
import uuid
from datetime import UTC, date, datetime

from spark_jobs.common.spark_session import POSTGRES_JDBC, build_session
from spark_jobs.conform.market import (
    conform_corporate_actions,
    conform_fx_rates,
    conform_interest_rates,
    conform_prices,
)
from spark_jobs.conform.securities import conform_securities, read_security_master
from spark_jobs.ingest.load_bronze import _record_run
from tessera_core.settings import Settings


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args()

    spark = build_session(Settings(), "conform", extra_packages=(POSTGRES_JDBC,))
    spark.sparkContext.setLogLevel("WARN")
    run_id, started = str(uuid.uuid4()), datetime.now(UTC)

    snapshot, xref = read_security_master(spark)
    opened, closed = conform_securities(spark, snapshot, xref)
    print(
        f"reference.securities: {opened} versions opened, {closed} closed "
        f"({snapshot.count()} in the security master)"
    )
    for job in (
        conform_prices,
        conform_fx_rates,
        conform_interest_rates,
        conform_corporate_actions,
    ):
        result = job(spark, args.date)
        print(
            f"{job.__name__}: inserted={result.inserted} closed={result.closed} "
            f"rejected={result.rejected}"
        )
    _record_run(spark, run_id, "conform", args.date, started, "SUCCESS")


if __name__ == "__main__":
    main()

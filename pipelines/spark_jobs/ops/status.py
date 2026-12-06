"""Yes/no questions the orchestrator's sensors and guards ask (P06 deep dive §3-4).

    python -m spark_jobs.ops.status manifest-loaded --date D --sources a,b,c   # 0 yes, 1 not yet
    python -m spark_jobs.ops.status nav-signed-off  --date D                   # 0 yes, 1 not yet

Exit 0 means the condition holds, 1 that it does not hold yet; any other code is an error (the
sensor raises instead of waiting). Only the yes/no lives here, so the same functions also serve
the published-date guard in run_engines.
"""

from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as func

MANIFEST, NAV = "tessera.meta.ingestion_manifest", "tessera.accounting.nav"
LOADED = ("LOADED", "VALIDATED")


def missing_sources(spark: SparkSession, d: date, sources: list[str]) -> list[str]:
    """Sources with no file LOADED/VALIDATED for the business date."""
    present = {
        r.source
        for r in spark.table(MANIFEST)
        .where((func.col("business_date") == func.lit(d)) & func.col("status").isin(*LOADED))
        .select("source")
        .distinct()
        .collect()
    }
    return [s for s in sources if s not in present]


def nav_signed_off(spark: SparkSession, d: date) -> bool:
    """True if the date's current NAV (latest version per class) is SIGNED_OFF."""
    latest = (
        spark.table(NAV)
        .where(func.col("business_date") == func.lit(d))
        .groupBy("fund_id", "share_class_id")
        .agg(func.max_by("nav_status", "nav_version").alias("status"))
        .collect()
    )
    return bool(latest) and all(r.status == "SIGNED_OFF" for r in latest)


def refuse_if_published(spark: SparkSession, d: date, run_mode: str) -> None:
    """The published-date guard (P06 deep dive §4): a signed-off date is never overwritten by a
    normal run; corrections go through the restatement DAG. Exit 2 = data failure, no retry."""
    if run_mode != "RESTATEMENT" and nav_signed_off(spark, d):
        raise SystemExit(2)


def main() -> None:
    import argparse

    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description="Orchestrator yes/no checks")
    parser.add_argument("check", choices=["manifest-loaded", "nav-signed-off"])
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--sources", default="")
    args = parser.parse_args()
    spark = build_session(Settings(), f"status:{args.check}")
    spark.sparkContext.setLogLevel("ERROR")
    if args.check == "manifest-loaded":
        missing = missing_sources(spark, args.date, [s for s in args.sources.split(",") if s])
        print(f"{args.date}: missing {missing}" if missing else f"{args.date}: all loaded")
        raise SystemExit(1 if missing else 0)
    signed = nav_signed_off(spark, args.date)
    print(f"{args.date}: {'signed off' if signed else 'not signed off yet'}")
    raise SystemExit(0 if signed else 1)


if __name__ == "__main__":
    main()

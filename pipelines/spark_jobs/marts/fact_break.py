"""recon.breaks -> ops_mart.fact_break for one business date (P05 step 17).

    make fact-break DATE=2026-03-17

Gold, derived: the date's partition is replaced atomically, so a re-run is idempotent. The
snapshot holds breaks open on D and those closed on D, so `is_cleared_today` rows are included;
dashboards counting the ageing of OPEN breaks filter `NOT is_cleared_today`.
"""

from datetime import date

from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as func

SOURCE, TARGET = "tessera.recon.breaks", "tessera.ops_mart.fact_break"


def age_bucket(age: Column) -> Column:
    """Same buckets as engines.recon.kpis.age_bucket: 0, 1, 2-5, 6-20, >20."""
    return (
        func.when(age <= 1, age.cast("string"))
        .when(age <= 5, func.lit("2-5"))
        .when(age <= 20, func.lit("6-20"))
        .otherwise(func.lit(">20"))
    )


PREDICTION_COLUMNS = [
    ("predicted_cause", "string"), ("predicted_cause_2", "string"), ("cause_prob_1", "double"),
    ("cause_prob_2", "double"), ("shap_top", "string"), ("model_name", "string"),
    ("model_version", "string"),
]  # fmt: skip


def build_fact_break(spark: SparkSession, business_date: date) -> int:
    d = func.lit(business_date)
    fact = (
        spark.table(SOURCE)
        .where(func.col("business_date") == d)
        .select(
            "business_date",
            "break_id",
            "recon_type",
            "break_type",
            "counterparty_id",
            "book_id",
            "security_id",
            "currency",
            "abs_diff_base",
            "age_bd",
            age_bucket(func.col("age_bd")).alias("age_bucket"),
            "status",
            func.coalesce("predicted_cause", "rule_cause_hint").alias("cause"),
            (func.col("first_seen_date") == d).alias("is_new_today"),
            func.col("status").isin("RESOLVED", "AUTO_CLEARED").alias("is_cleared_today"),
            # P08 prediction columns: empty here, filled by ml_scoring.score_breaks (runs after).
            *[func.lit(None).cast(t).alias(c) for c, t in PREDICTION_COLUMNS],
        )
    )
    rows = fact.collect()  # a day's breaks: dozens of rows
    out = spark.createDataFrame(rows, spark.table(TARGET).schema)
    out.writeTo(TARGET).overwrite(func.col("business_date") == d)
    return len(rows)


def main() -> None:
    import argparse

    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description="recon.breaks -> ops_mart.fact_break")
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    spark = build_session(Settings(), "fact_break")
    spark.sparkContext.setLogLevel("WARN")
    print(f"{args.date}: {build_fact_break(spark, args.date)} rows")


if __name__ == "__main__":
    main()

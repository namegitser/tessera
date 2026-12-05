"""Gold ops_mart for one business date (P03 step 18; deep dive §11; blueprint §5.4, §5.9).

    make engines DATE=2026-03-16 STEP=ops_mart

fact_nav_daily: the latest NAV version of each class with its fees and the attribution residual.
fact_position_daily: positions with their valuation and price quality. dim_security: every SCD2
version of the securities. Facts overwrite their date; the dimension is rebuilt in full.
"""

from datetime import date, datetime

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as func

NAV_FACT = "tessera.ops_mart.fact_nav_daily"
POSITION_FACT = "tessera.ops_mart.fact_position_daily"
DIM_SECURITY = "tessera.ops_mart.dim_security"


def build_ops_mart(spark: SparkSession, d: date, k: datetime) -> dict[str, int]:
    on_date = func.col("business_date") == func.lit(d)
    latest = Window.partitionBy("share_class_id").orderBy(func.col("nav_version").desc())
    navs = (
        spark.table("tessera.accounting.nav")
        .where(on_date)
        .withColumn("_rank", func.row_number().over(latest))
        .where("_rank = 1")
    )
    fees = (
        spark.table("tessera.accounting.fees")
        .where(on_date)
        .groupBy("share_class_id")
        .agg(
            func.sum(
                func.when(func.col("fee_type") == "MGMT_FEE", func.col("accrued_today"))
            ).alias("mgmt_fee_accrued"),
            func.sum(
                func.when(func.col("fee_type") == "PERF_FEE", func.col("accrued_today"))
            ).alias("perf_fee_accrued"),
        )
    )
    nav_fact = navs.join(fees, "share_class_id", "left").select(
        "business_date",
        "fund_id",
        "share_class_id",
        "nav",
        "shares_outstanding",
        "nav_per_share",
        "nav_status",
        "nav_version",
        "knowledge_cutoff",
        "daily_return",
        "mgmt_fee_accrued",
        "perf_fee_accrued",
        func.col("attribution_residual").alias("residual_base"),
        "tolerance_flag",
    )
    positions = (
        spark.table("tessera.accounting.positions_eod")
        .where(on_date)
        .select(
            "business_date",
            "book_id",
            "security_id",
            "quantity",
            "mv_local",
            "mv_base",
            "unrealised_base",
            "price_source",
            "price_quality",
        )
    )
    nav_fact.writeTo(NAV_FACT).overwrite(on_date)
    positions.writeTo(POSITION_FACT).overwrite(on_date)
    spark.table("tessera.reference.securities").select(*spark.table(DIM_SECURITY).columns).writeTo(
        DIM_SECURITY
    ).overwrite(func.lit(True))
    return {"fact_nav_daily": nav_fact.count(), "fact_position_daily": positions.count()}

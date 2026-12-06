"""One day's ml_features partitions -> Parquet for Feast's offline store (P09 step 10; ADR 0019).

    make feast-export DATE=2026-03-17

Feast's Spark offline store needs pyspark 4 and Tessera runs Spark 3.5, so Spark reads Iceberg and
writes one small Parquet file per view and day; Feast reads those (file offline store) and
materialises them into Redis. Booleans become 0/1 integers and decimals floats: these are model
inputs, never books. Re-running a day rewrites its file (idempotent).
"""

from datetime import date
from pathlib import Path

import pyarrow as pa  # type: ignore[import-untyped]  # no official stubs
import pyarrow.parquet as pq  # type: ignore[import-untyped]
from pyspark.sql import SparkSession
from pyspark.sql import functions as func

OUT = Path(__file__).resolve().parents[3] / "data" / "feast" / "offline"
VIEWS = {
    "price_anomaly_features": (
        "security_id",
        [
            "ret_1d",
            "ret_z_own",
            "ret_vs_sector",
            "ret_vs_beta_index",
            "vendor_disagreement_bp",
            "days_unchanged",
            "pct_outside_52w",
            "ewma_vol_daily",
        ],
    ),
    "break_features": (
        "break_id",
        [
            "security_type",
            "days_since_trade",
            "ca_within_3d",
            "unsettled_qty_match",
            "sec_break_rate_60d",
            "existed_yesterday",
        ],
    ),
}


def _plain(v: object) -> object:
    if isinstance(v, bool):
        return int(v)
    if v is not None and type(v).__name__ == "Decimal":
        return float(v)  # type: ignore[arg-type]
    return v


def export(spark: SparkSession, d: date, out: Path = OUT) -> dict[str, int]:
    counts = {}
    for view, (key, columns) in VIEWS.items():
        rows = (
            spark.table(f"tessera.ml_features.{view}").where(func.col("as_of_date") == d).collect()
        )
        extra = ["price"] if view == "price_anomaly_features" else []
        records = []
        for r in rows:
            rec = {key: r[key], "as_of_ts": r["as_of_ts"]} | {c: _plain(r[c]) for c in columns}
            if extra:
                rec["prev_close"] = _plain(
                    r["price"]
                )  # the official close a next-day tick compares to
            records.append(rec)
        target = out / view / f"as_of_date={d}.parquet"
        target.parent.mkdir(parents=True, exist_ok=True)
        if records:
            pq.write_table(pa.Table.from_pylist(records), target)
        counts[view] = len(records)
    return counts


def main() -> None:  # pragma: no cover (needs the live stack)
    import argparse

    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description="ml_features -> Parquet for Feast")
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    print(f"{args.date}: {export(build_session(Settings(), 'feast_export'), args.date)}")


if __name__ == "__main__":
    main()

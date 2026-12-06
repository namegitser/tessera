"""ml_features.break_labels and borrower_labels over a date range (P08 step 6; ADR 0017 amendment).

    make ml-labels FROM=2026-03-02 TO=2026-03-27

OFFLINE ONLY: this is the one platform job that may see the simulator's answer key (through
tessera_features.labels, as the read-only sim_eval login). It is never part of a DAG, and no scoring
code may import the label builder (the ADR 0017 isolation test). Labels look forward on
purpose; label_known_from records when each became known, so training cutoffs can filter on it.
"""

from collections import defaultdict
from datetime import UTC, date, datetime, timedelta
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as func

from spark_jobs.ml_features.build_features import FINANCIALS
from tessera_features.break_features import BreakRow
from tessera_features.labels import Fault, borrower_label, label_breaks

__all__ = ["OUT_BORROWERS", "OUT_BREAKS", "Fault", "run"]

BREAKS = "tessera.recon.breaks"
HISTORY = "tessera.recon.break_history"
OUT_BREAKS = "tessera.ml_features.break_labels"
OUT_BORROWERS = "tessera.ml_features.borrower_labels"


def _write(
    spark: SparkSession, table: str, rows: list[dict[str, Any]], column: str, start: date, end: date
) -> int:
    schema = spark.table(table).schema
    frame = spark.createDataFrame(
        [tuple(r.get(f.name) for f in schema.fields) for r in rows], schema
    )
    frame.writeTo(table).overwrite(func.col(column).between(start, end))
    return len(rows)


def run(spark: SparkSession, start: date, end: date, faults: list[Fault]) -> dict[str, int]:
    breaks = [
        BreakRow(**{f: getattr(b, f) for f in BreakRow.__dataclass_fields__})
        for b in spark.table(BREAKS).where(func.col("business_date").between(start, end)).collect()
    ]
    analyst: dict[str, tuple[str, datetime]] = {}
    for r in (
        spark.table(HISTORY).where("resolution_code IS NOT NULL").orderBy("event_ts").collect()
    ):
        analyst[r.break_id] = (
            r.resolution_code,
            r.event_ts.astimezone(UTC),
        )  # the latest code wins
    break_rows = [vars(lbl) for lbl in label_breaks(breaks, faults, analyst)]

    quarters: dict[str, list[Any]] = defaultdict(list)
    for r in spark.table(FINANCIALS).where("is_current AND headroom_pct IS NOT NULL").collect():
        quarters[r.loan_id].append((r.period_end, r.headroom_pct, r.known_from.astimezone(UTC)))
    borrower_rows = []
    d = start
    while d <= end:
        if d.weekday() < 5:
            for loan_id, qs in sorted(quarters.items()):
                breach, known = borrower_label(d, qs)
                borrower_rows.append(
                    {
                        "loan_id": loan_id,
                        "as_of_date": d,
                        "label_breach_2q": breach,
                        "label_known_from": known,
                    }
                )
        d += timedelta(days=1)
    return {
        "break_labels": _write(spark, OUT_BREAKS, break_rows, "business_date", start, end),
        "borrower_labels": _write(spark, OUT_BORROWERS, borrower_rows, "as_of_date", start, end),
    }


def main() -> None:  # pragma: no cover (needs the live stack and the sim database)
    import argparse
    import os

    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings
    from tessera_features.labels import load_faults

    parser = argparse.ArgumentParser(
        description="ML training labels (offline; reads the answer key)"
    )
    parser.add_argument("--from", dest="start", type=date.fromisoformat, required=True)
    parser.add_argument("--to", dest="end", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    faults = load_faults(args.start, args.end, os.environ["TESSERA_PG_SIM_EVAL_PASSWORD"])
    spark = build_session(Settings(), "ml_labels")
    print(f"{args.start}..{args.end}: {run(spark, args.start, args.end, faults)}")


if __name__ == "__main__":
    main()

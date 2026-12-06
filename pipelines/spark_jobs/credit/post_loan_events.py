"""credit_staging postings -> bitemporal credit.loan_events / credit.rate_resets (P10 step 11).

    make post-loan-events          # every 15 min and as the first credit task of eod_close

Pending postings (merged_at IS NULL) are MERGEd with spark_jobs.common.bitemporal.bitemporal_merge:
a new event inserts, a changed one closes the old version and adds a new one, an unchanged one
does nothing, so a re-run adds no rows. The fund's interest for a rate reset is recomputed from
the terms with the shared day-count function; the agent bank's figure is kept beside it.
"""

import json
from datetime import UTC, date
from decimal import Decimal
from typing import Any

from pyspark.sql import SparkSession

from spark_jobs.common.bitemporal import bitemporal_merge
from tessera_core.credit.daycount import interest, period_days

EVENTS = "tessera.credit.loan_events"
RESETS = "tessera.credit.rate_resets"


def _dec(n: dict[str, Any], key: str) -> Decimal | None:
    return Decimal(n[key]) if n.get(key) is not None else None


def event_row(p: dict[str, Any]) -> dict[str, Any]:
    n = p["payload"]
    return {
        "loan_event_id": f"{p['source_document_id']}:{p['event_seq']}",
        "loan_id": p["loan_id"],
        "event_type": p["event_type"],
        "effective_date": p["effective_date"],
        "amount": p["amount"],
        "currency": n.get("currency", "USD"),
        "principal_before": _dec(n, "principal_before"),
        "principal_after": _dec(n, "principal_after") or _dec(n, "new_principal"),
        "source_document_id": p["source_document_id"],
        "posting_basis": p["posting_basis"],
        "approved_by": p["approved_by"],
        "valid_from": p["effective_date"],
        "valid_to": None,
        "known_from": p["posted_at"].astimezone(UTC),
        "_ingest_id": f"posting:{p['source_document_id']}:{p['event_seq']}",
    }


def reset_row(p: dict[str, Any]) -> dict[str, Any]:
    n = p["payload"]
    start, end = date.fromisoformat(n["period_start"]), date.fromisoformat(n["period_end"])
    all_in = Decimal(n["all_in_rate_pct"])
    return {
        "loan_id": p["loan_id"],
        "fixing_date": None,
        "period_start": start,
        "period_end": end,
        "ref_rate_name": "SOFR",
        "ref_rate": Decimal(n["reference_rate_pct"]),
        "spread": Decimal(n["spread_pct"]),
        "floor": Decimal(n["floor_pct"]) if n.get("floor_pct") is not None else None,
        "all_in_rate": all_in,
        "day_count": "ACT/360",
        "stated_interest": Decimal(n["interest_amount"]),
        "computed_interest": interest(
            Decimal(n["principal"]), all_in / 100, period_days(start, end)
        ),
        "source_document_id": p["source_document_id"],
        "valid_from": start,
        "valid_to": None,
        "known_from": p["posted_at"].astimezone(UTC),
        "_ingest_id": f"posting:{p['source_document_id']}:{p['event_seq']}",
    }


def _frame(spark: SparkSession, table: str, rows: list[dict[str, Any]]):  # type: ignore[no-untyped-def]
    fields = [
        f for f in spark.table(table).schema.fields if f.name not in ("known_to", "is_current")
    ]
    from pyspark.sql.types import StructType

    return spark.createDataFrame(
        [tuple(r[f.name] for f in fields) for r in rows], StructType(fields)
    )


def merge(spark: SparkSession, postings: list[dict[str, Any]]) -> dict[str, int]:
    events = [event_row(p) for p in postings]
    resets = [reset_row(p) for p in postings if p["event_type"] == "RATE_RESET"]
    out = {"loan_events": 0, "rate_resets": 0}
    if events:
        values = ["amount", "principal_before", "principal_after", "posting_basis", "approved_by"]
        out["loan_events"] = bitemporal_merge(
            spark, EVENTS, _frame(spark, EVENTS, events), ["loan_event_id"], values
        ).inserted
    if resets:
        values = [
            "ref_rate",
            "spread",
            "floor",
            "all_in_rate",
            "stated_interest",
            "computed_interest",
            "period_end",
        ]
        out["rate_resets"] = bitemporal_merge(
            spark, RESETS, _frame(spark, RESETS, resets), ["loan_id", "period_start"], values
        ).inserted
    return out


def main() -> None:  # pragma: no cover (needs the live stack)
    import psycopg
    from psycopg.rows import dict_row

    from spark_jobs.common.incidents import ops_dsn
    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    with psycopg.connect(ops_dsn(), row_factory=dict_row) as conn:
        rows = conn.execute(
            "SELECT * FROM credit_staging.loan_event_postings WHERE merged_at IS NULL"
        ).fetchall()
        postings = [
            r
            | {
                "payload": r["payload"]
                if isinstance(r["payload"], dict)
                else json.loads(r["payload"])
            }
            for r in rows
        ]
        counts = merge(build_session(Settings(), "post_loan_events"), postings)
        # only the rows read above: a posting that arrived meanwhile stays pending for the next run
        for p in postings:
            conn.execute(
                "UPDATE credit_staging.loan_event_postings SET merged_at = now()"
                " WHERE source_document_id = %s AND event_seq = %s",
                (p["source_document_id"], p["event_seq"]),
            )
    print(f"{len(postings)} pending postings -> {counts}")


if __name__ == "__main__":
    main()

"""A quality gate: run its checks, record every result, then decide (P06 deep dive §9, §11).

    python -m spark_jobs.quality.gate --gate GATE_1 --date 2026-03-16     # eod_close node 3

Order matters: results go to meta.dq_results BEFORE the decision, so a failed gate always leaves
evidence. Then:
    BLOCK check FAIL or ERROR  -> one SEV1 incident per check; the job exits 2 (data failure:
                                  the operator fails the task at once, no retry)
    WARN check FAIL or ERROR   -> route "review": the offending keys go to ops.price_review_queue
                                  (the NAV pack lists them); otherwise a SEV3 incident (digest)
Incident ids are deterministic per (dag, date, check), so re-running a gate updates the same
incident (occurrences + 1) instead of opening a second one.
"""

import argparse
import json
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any, Protocol

from pyspark.sql import SparkSession

from spark_jobs.common.dq import write_results
from spark_jobs.common.job_runs import record_run
from spark_jobs.quality.checks import Check, load_checks, run_check


class GateFailed(Exception):  # noqa: N818 (reads as a sentence: raise GateFailed)
    """At least one BLOCK check did not pass."""


class Sink(Protocol):
    """Where a gate sends what humans must see (Postgres in production, a list in specs)."""

    def incident(self, row: dict[str, Any], severity: str, summary: str) -> None: ...

    def review(self, row: dict[str, Any], keys: list[str]) -> None: ...


@dataclass(frozen=True)
class GateResult:
    rows: list[dict[str, Any]]
    blocking: list[dict[str, Any]]
    warnings: list[dict[str, Any]]


def decide(rows: Sequence[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Pure: (blocking, warnings). Anything but PASS counts: an ERROR is a failure (fail closed)."""
    blocking = [r for r in rows if r["severity"] == "BLOCK" and r["status"] != "PASS"]
    warnings = [r for r in rows if r["severity"] == "WARN" and r["status"] != "PASS"]
    return blocking, warnings


def run_gate(
    spark: SparkSession,
    gate: str,
    business_date: date,
    sink: Sink,
    checks: list[Check] | None = None,
) -> GateResult:
    """Run the gate's checks (or `checks`), record them, route them; raise GateFailed to block."""
    started = datetime.now(UTC)
    todo = load_checks(gate) if checks is None else checks
    routes = {c.name: c.route for c in todo}
    rows = [run_check(spark, c, business_date) for c in todo]
    write_results(spark, rows)  # evidence first
    blocking, warnings = decide(rows)
    for row in warnings:
        if routes[row["check_name"]] == "review":
            sink.review(row, json.loads(row["unexpected_sample"]))
        else:
            sink.incident(row, "SEV3", _summary(row))
    for row in blocking:
        sink.incident(row, "SEV1", _summary(row))
    record_run(
        spark,
        f"quality_gate:{gate}",
        business_date,
        started,
        "FAILED" if blocking else "SUCCESS",
        inputs=sorted({c.dataset for c in todo}),
        outputs=["tessera.meta.dq_results"],
        error="; ".join(r["check_name"] for r in blocking) or None,
    )
    if blocking:
        raise GateFailed(f"{gate}: {len(blocking)} blocking check(s) failed: " + _names(blocking))
    return GateResult(rows, blocking, warnings)


def _summary(row: dict[str, Any]) -> str:
    """One human-readable line for the incident."""
    if row["status"] == "ERROR":
        return f"{row['check_name']} could not run (counts as failed): {row['observed_value']}"
    return (
        f"{row['check_name']} {row['status']} on {row['business_date']}: "
        f"{row['unexpected_count']} unexpected, e.g. {row['unexpected_sample']}"
    )


def _names(rows: list[dict[str, Any]]) -> str:
    return ", ".join(r["check_name"] for r in rows)


class PostgresSink:
    """Incidents (with their outbox row) and review items in the ops database."""

    def __init__(self, dsn: str) -> None:
        self.dsn = dsn

    def incident(self, row: dict[str, Any], severity: str, summary: str) -> None:
        from spark_jobs.common.incidents import raise_incident

        raise_incident(
            self.dsn,
            row["business_date"],
            row["check_name"],
            severity,
            summary,
            check_family=row["check_family"],
            affected_datasets=[row["dataset"]],
            dq_result_ids=[row["dq_result_id"]],
        )

    def review(self, row: dict[str, Any], keys: list[str]) -> None:
        from spark_jobs.common.incidents import queue_for_review

        queue_for_review(self.dsn, row, keys)


def main() -> None:
    from spark_jobs.common.incidents import ops_dsn
    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--gate", required=True, choices=["GATE_1", "GATE_2", "NAV_RESIDUAL",
                                                          "PUBLISH"])  # fmt: skip
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    spark = build_session(Settings(), f"quality_gate_{args.gate}")
    try:
        result = run_gate(spark, args.gate, args.date, PostgresSink(ops_dsn()))
    except GateFailed as e:
        print(e)
        sys.exit(2)  # data failure: the operator fails the task without retrying
    print(f"{args.gate} {args.date}: {len(result.rows)} checks, {len(result.warnings)} warnings")


if __name__ == "__main__":
    main()

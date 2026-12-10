"""Daily canary (P13 §10): a small real-model eval sample, compared with its own 7-day median.

    TESSERA_RECORD_RUNS=1 MODEL=gateway python -m tessera_agents.evals.canary

Catches what no code review can: a provider changing behaviour behind an unchanged model id.
Each suite's score is recorded as `canary:<suite>` in ai.eval_records; a drop of more than
MAX_DROP (5 points) below the median of the previous 7 days exits 1, so the Airflow task fails
and its incident callback fires. The SLI exporter publishes the same drop for the alert rule.
"""

import os
import statistics
import sys
from decimal import Decimal
from typing import Any

MAX_DROP = Decimal("0.05")
SAMPLE = {"extraction": 10}  # notices per run; the copilot runs its whole (small) set


def drop_exceeded(score: Decimal, history: list[Decimal], max_drop: Decimal = MAX_DROP) -> bool:
    """True when the score is more than max_drop below the history's median (none: no alert)."""
    return bool(history) and statistics.median(history) - score > max_drop


def history(conn: Any, suite: str) -> list[Decimal]:  # pragma: no cover (live Postgres)
    rows = conn.execute(
        "SELECT score FROM ai.eval_records WHERE suite = %s AND run_at > now() - interval '7 days'"
        " ORDER BY run_at",
        (f"canary:{suite}",),
    ).fetchall()
    return [Decimal(str(r[0])) for r in rows]


def main() -> None:  # pragma: no cover (live model + Postgres)
    import psycopg

    from tessera_agents.evals import copilot, runner
    from tessera_agents.evals.records import record, resolved_models
    from tessera_core.ops_db import dsn

    model = os.environ.get("MODEL", "gateway")
    scores = {
        "extraction": Decimal(str(runner.run(SAMPLE["extraction"], model)["field_accuracy"])),
        "copilot": Decimal(str(copilot.run(model)["sql_result_match"])),
    }
    failed = []
    with psycopg.connect(dsn(), autocommit=True) as conn:
        for suite, score in scores.items():
            past = history(conn, suite)
            bad = drop_exceeded(score, past)
            median = statistics.median(past) if past else None
            record(
                conn,
                f"canary:{suite}",
                resolved_models(suite),
                float(score),
                float(median or score) - float(MAX_DROP),
                not bad,
                {"canary": True, "median_7d": str(median) if median is not None else None},
            )
            print(f"canary {suite}: {score} (7-day median {median}) {'DROP' if bad else 'ok'}")
            failed += [suite] if bad else []
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()

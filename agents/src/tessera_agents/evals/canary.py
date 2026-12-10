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


def released_served(conn: Any, suite: str) -> dict[str, list[str]] | None:  # pragma: no cover
    """Served models on the latest passing release record of the suite (None if not tracked)."""
    row = conn.execute(
        "SELECT details->'served_models' FROM ai.eval_records WHERE suite = %s AND passed"
        " ORDER BY run_at DESC LIMIT 1",
        (suite,),
    ).fetchone()
    return row[0] if row and row[0] else None


def main() -> None:  # pragma: no cover (live model + Postgres)
    import psycopg

    from tessera_agents.evals import copilot, runner
    from tessera_agents.evals.records import (
        record,
        resolved_models,
        same_as_fallback,
        served_changed,
        served_for,
    )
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
            served = served_for(suite)
            swapped = served_changed(released_served(conn, suite), served)
            no_fallback = same_as_fallback(served)
            record(
                conn,
                f"canary:{suite}",
                resolved_models(suite),
                float(score),
                float(median or score) - float(MAX_DROP),
                not (bad or swapped),
                {
                    "canary": True,
                    "median_7d": str(median) if median is not None else None,
                    "served_models": served,
                    "served_changed": swapped,
                    "fallback_is_primary": no_fallback,
                },
            )
            print(f"canary {suite}: {score} (7-day median {median}) {'DROP' if bad else 'ok'}")
            if swapped:  # the provider serves another model behind the same id: re-qualify
                print(f"  SERVED MODEL CHANGED for {swapped}: now {served}")
            if no_fallback:
                print(
                    f"  WARN fallback is the model already serving {no_fallback}: no real fallback"
                )
            failed += [suite] if bad or swapped else []
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()

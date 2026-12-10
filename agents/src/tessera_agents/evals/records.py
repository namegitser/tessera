"""Eval records and the unskippable gate (P13 §10; blueprint §9.9.9).

    python -m tessera_agents.evals.records check    # exit 1 unless every suite has a passing record

A model, prompt or graph change is only trusted after its suite passed with exactly that
combination. Three keys identify the combination:
- model_ids: the provider models the aliases resolve to in llm_config.yaml (pinned versions);
- prompt_version: SHA-256 prefix of the suite's prompt templates;
- graph_version: SHA-256 prefix of the agent's own code (graph + validation). A content hash, not
  the git SHA: an unrelated commit must not invalidate every record.
The eval CLIs write a row when TESSERA_RECORD_RUNS=1. Services that run an agent call
`assert_passing` at startup and refuse to start without a matching passing record. There is no
bypass flag: the way through is to run the eval.
"""

import hashlib
import json
import sys
import uuid
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml

from tessera_agents.tracing import graph_version as git_sha

AGENTS = Path(__file__).resolve().parents[3]  # agents/
REPO = AGENTS.parent
SUITES: dict[str, dict[str, list[str]]] = {
    "extraction": {
        "aliases": ["tessera-small", "tessera-large"],
        "prompts": ["extract_notice.md"],
        "code": [
            "agents/src/tessera_agents/graphs/extraction.py",
            "libs/tessera_core/src/tessera_core/credit/validation.py",
            "libs/tessera_core/src/tessera_core/credit/normalise.py",
            "libs/tessera_core/src/tessera_core/credit/schemas.py",
        ],
    },
    "copilot": {
        "aliases": ["tessera-small", "tessera-large"],
        "prompts": ["copilot_sql.md", "copilot_answer.md"],
        "code": [
            "agents/src/tessera_agents/graphs/copilot.py",
            "libs/tessera_core/src/tessera_core/queries/sql.py",
        ],
    },
}


def _hash(paths: list[Path]) -> str:
    h = hashlib.sha256()
    for p in paths:
        h.update(p.read_bytes())
    return h.hexdigest()[:16]


def prompt_version(suite: str) -> str:
    return _hash([AGENTS / "prompts" / n for n in SUITES[suite]["prompts"]])


def graph_version(suite: str) -> str:
    return _hash([REPO / p for p in SUITES[suite]["code"]])


def resolved_models(suite: str, config: Path = AGENTS / "llm_config.yaml") -> list[str]:
    """Provider model ids behind the suite's aliases, e.g. ['gemini/gemini-3.1-flash-lite', ...]."""
    models = {
        m["model_name"]: m["litellm_params"]["model"]
        for m in yaml.safe_load(config.read_text())["model_list"]
    }
    return sorted({models[a] for a in SUITES[suite]["aliases"]})


def served_for(suite: str) -> dict[str, list[str]]:
    """The models that actually answered each of the suite's aliases in this process."""
    from tessera_agents.tracing import SERVED

    return {a: sorted(SERVED[a]) for a in SUITES[suite]["aliases"] if a in SERVED}


def served_changed(released: dict[str, list[str]] | None, today: dict[str, list[str]]) -> list[str]:
    """Aliases whose served models differ from the release record's (a provider-side swap)."""
    if not released:
        return []  # a record from before served models were tracked: nothing to compare
    return sorted(a for a in today if a in released and set(today[a]) != set(released[a]))


def same_as_fallback(
    served: dict[str, list[str]], config: Path = AGENTS / "llm_config.yaml"
) -> list[str]:
    """Aliases whose fallback is the very model already serving them: no real fallback."""
    spec = yaml.safe_load(config.read_text())
    models = {m["model_name"]: m["litellm_params"]["model"] for m in spec["model_list"]}
    fallbacks = {
        k: v for f in spec.get("router_settings", {}).get("fallbacks", []) for k, v in f.items()
    }
    return sorted(
        alias
        for alias, backups in fallbacks.items()
        if alias in served and any(models[b].split("/", 1)[-1] in served[alias] for b in backups)
    )


def record(
    conn: Any,
    suite: str,
    model_ids: list[str],
    score: float,
    threshold: float,
    passed: bool,
    details: dict[str, Any],
) -> str:
    run_id = str(uuid.uuid4())
    base = suite.split(":")[-1]  # "canary:copilot" is versioned like "copilot"
    conn.execute(
        "INSERT INTO ai.eval_records (eval_run_id, suite, model_ids, prompt_version, graph_version,"
        " score,"
        " threshold, passed, details, git_sha) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            run_id,
            suite,
            model_ids,
            prompt_version(base),
            graph_version(base),
            Decimal(str(round(score, 6))),
            Decimal(str(round(threshold, 6))),
            passed,
            json.dumps(details),
            git_sha(),
        ),
    )
    return run_id


def has_passing(conn: Any, suite: str, model_ids: list[str]) -> bool:
    """The LATEST record for exactly these models, prompts and code decides. An older pass must
    not reopen the gate after a newer fail on the same versions: that is "re-run until green"
    (found in the verification pass: a 23/26 pass, then a 22/26 fail, and the gate stayed open)."""
    row = conn.execute(
        "SELECT passed FROM ai.eval_records WHERE suite = %s AND model_ids = %s"
        " AND prompt_version = %s AND graph_version = %s ORDER BY run_at DESC LIMIT 1",
        (suite, model_ids, prompt_version(suite), graph_version(suite)),
    ).fetchone()
    return bool(row and row[0])


def assert_passing(conn: Any, suites: list[str]) -> None:
    """Refuse to start (SystemExit) unless each suite passed with today's models, prompts, code."""
    missing = [s for s in suites if not has_passing(conn, s, resolved_models(s))]
    if missing:
        raise SystemExit(
            f"refusing to start: no passing eval record for {', '.join(missing)} with models "
            f"{[resolved_models(s) for s in missing]} at the current prompt and graph versions. "
            f"Run: TESSERA_RECORD_RUNS=1 make eval AGENT=<suite> MODEL=gateway"
        )


def record_from_cli(
    suite: str, model: str, score: float, threshold: float, passed: bool, details: dict[str, Any]
) -> None:  # pragma: no cover (live Postgres)
    import os

    if os.environ.get("TESSERA_RECORD_RUNS") != "1":
        return
    import psycopg

    from tessera_core.ops_db import dsn

    ids = resolved_models(suite) if model == "gateway" else ["mock"]
    served = served_for(suite)
    with psycopg.connect(dsn(), autocommit=True) as conn:
        run_id = record(
            conn, suite, ids, score, threshold, passed, details | {"served_models": served}
        )
    print(f"eval record {run_id}: {suite} {ids} passed={passed} served={served}")


def main() -> None:  # pragma: no cover (CLI)
    import psycopg

    from tessera_core.ops_db import dsn

    if sys.argv[1:2] != ["check"]:
        raise SystemExit("usage: python -m tessera_agents.evals.records check")
    with psycopg.connect(dsn()) as conn:
        assert_passing(conn, list(SUITES))
    print("eval records: every suite has a passing record for the current models, prompts and code")


if __name__ == "__main__":
    main()

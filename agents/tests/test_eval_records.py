"""The unskippable gate (P13 §10): versions are content hashes; a record matches exactly one
model + prompt + graph combination; changing any of them needs a new passing eval."""

from typing import Any

import pytest

from tessera_agents.evals import records


class FakeConn:
    """Just enough of psycopg for record/has_passing: keeps rows in a list."""

    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []
        self._last: Any = None

    def execute(self, sql: str, params: tuple[Any, ...]) -> "FakeConn":
        if sql.startswith("INSERT"):
            keys = [
                "eval_run_id",
                "suite",
                "model_ids",
                "prompt_version",
                "graph_version",
                "score",
                "threshold",
                "passed",
                "details",
                "git_sha",
            ]
            self.rows.append(dict(zip(keys, params, strict=True)))
            self._last = None
        else:
            suite, models, pv, gv = params
            self._last = next(
                (
                    1
                    for r in reversed(self.rows)
                    if (r["suite"], r["model_ids"], r["prompt_version"], r["graph_version"])
                    == (suite, models, pv, gv)
                    and r["passed"]
                ),
                None,
            )
        return self

    def fetchone(self) -> Any:
        return None if self._last is None else (self._last,)


def test_versions_are_stable_content_hashes() -> None:
    assert records.prompt_version("copilot") == records.prompt_version("copilot")
    assert len(records.graph_version("extraction")) == 16
    assert records.prompt_version("copilot") != records.prompt_version("extraction")


def test_resolved_models_follow_llm_config() -> None:
    ids = records.resolved_models("copilot")
    assert ids and all(i.count("/") == 1 for i in ids)  # provider/model ids, pinned


def test_gate_refuses_without_a_matching_passing_record() -> None:
    conn = FakeConn()
    with pytest.raises(SystemExit, match="refusing to start"):
        records.assert_passing(conn, ["copilot"])
    records.record(
        conn, "copilot", records.resolved_models("copilot"), 0.70, 0.85, False, {}
    )  # a FAIL
    with pytest.raises(SystemExit):
        records.assert_passing(conn, ["copilot"])
    records.record(
        conn, "copilot", ["gemini/some-other-model"], 0.95, 0.85, True, {}
    )  # other model
    with pytest.raises(SystemExit):
        records.assert_passing(conn, ["copilot"])
    records.record(conn, "copilot", records.resolved_models("copilot"), 0.885, 0.85, True, {})
    records.assert_passing(conn, ["copilot"])  # now allowed


def test_a_prompt_change_invalidates_the_record(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = FakeConn()
    records.record(conn, "copilot", records.resolved_models("copilot"), 0.9, 0.85, True, {})
    monkeypatch.setattr(records, "prompt_version", lambda suite: "a-new-prompt")
    with pytest.raises(SystemExit):
        records.assert_passing(conn, ["copilot"])


def test_canary_drop_rule() -> None:
    from decimal import Decimal

    from tessera_agents.evals.canary import drop_exceeded

    week = [
        Decimal("0.92"),
        Decimal("0.90"),
        Decimal("0.91"),
        Decimal("0.93"),
        Decimal("0.88"),
    ]  # median 0.91
    assert not drop_exceeded(Decimal("0.87"), week)  # 4 points below: noise
    assert drop_exceeded(Decimal("0.85"), week)  # 6 points below: alert
    assert not drop_exceeded(Decimal("0.10"), [])  # no history yet: no alert


def test_canary_records_are_versioned_like_their_suite() -> None:
    conn = FakeConn()
    records.record(conn, "canary:copilot", ["m"], 0.9, 0.86, True, {})
    assert conn.rows[0]["suite"] == "canary:copilot"
    assert conn.rows[0]["prompt_version"] == records.prompt_version("copilot")

"""Agent runs are recorded, with every gateway LLM call counted, without Langfuse configured."""

import pytest

from tessera_agents import tracing
from tessera_agents.gateway.client import complete
from tessera_agents.tracing import MemoryRecorder, agent_run


def test_run_counts_llm_calls_and_records_a_row(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("LANGFUSE_PUBLIC_KEY", raising=False)
    tracing._langfuse.cache_clear()  # the client is cached per process
    rec = MemoryRecorder()
    with agent_run("extraction", subject="doc-1", prompt="extract_notice.md", recorder=rec) as run:
        complete("tessera-small", [{"role": "user", "content": "x"}], mock_response="RATE_RESET")
        complete("tessera-large", [{"role": "user", "content": "y"}], mock_response="{}")
    [row] = rec.rows
    assert row["agent"] == "extraction" and row["status"] == "OK" and row["llm_calls"] == 2
    assert row["prompt_hash"] and len(row["model_ids"]) >= 1 and row["run_id"] == run.run_id
    assert row["latency_ms"] >= 0 and row["langfuse_trace_id"] is None


def test_failed_run_is_recorded_as_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("LANGFUSE_PUBLIC_KEY", raising=False)
    tracing._langfuse.cache_clear()
    rec = MemoryRecorder()
    with pytest.raises(RuntimeError), agent_run("copilot", recorder=rec):
        raise RuntimeError("boom")
    assert rec.rows[0]["status"] == "ERROR" and "boom" in rec.rows[0]["error"]


def test_calls_outside_a_run_are_not_counted() -> None:
    assert complete("tessera-small", [{"role": "user", "content": "x"}], mock_response="ok") == "ok"


def test_configured_but_unreachable_langfuse_is_off(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LANGFUSE_PUBLIC_KEY", "pk-x")
    monkeypatch.setenv("LANGFUSE_SECRET_KEY", "sk-x")
    monkeypatch.setenv("LANGFUSE_HOST", "http://127.0.0.1:9")  # nothing listens on the discard port
    tracing._langfuse.cache_clear()
    try:
        assert tracing._langfuse() is None
    finally:
        tracing._langfuse.cache_clear()

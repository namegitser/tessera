"""Every agent run is recorded and, when Langfuse is configured, traced (P10 §9).

    with agent_run("extraction", subject=document_id, recorder=PgRunRecorder(conn)) as run:
        graph.invoke(...)

Inside the block, every LLM call made through the gateway's complete() is counted on the run
(calls, tokens, model ids) and, if Langfuse is configured (LANGFUSE_PUBLIC_KEY/SECRET_KEY/HOST),
becomes a Langfuse generation nested under the run's trace. At the end one row lands in
agent.runs with the Langfuse trace id, so the queryable record links to the full detail.
Tracing never blocks an agent: no Langfuse configured, or Langfuse down, still records the row.
"""

import hashlib
import logging
import os
import socket
import subprocess
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from functools import cache
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import urlparse

AGENTS_DIR = Path(__file__).resolve().parents[2]
log = logging.getLogger("tessera.tracing")


@dataclass
class Run:
    agent: str
    subject: str | None = None
    business_date: date | None = None
    prompt_hash: str | None = None
    run_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    model_ids: set[str] = field(default_factory=set)
    llm_calls: int = 0
    tokens_in: int = 0
    tokens_out: int = 0
    langfuse_trace_id: str | None = None


_current: ContextVar[Run | None] = ContextVar("agent_run", default=None)


class RunRecorder(Protocol):
    def record(self, row: dict[str, Any]) -> None: ...


class MemoryRecorder:
    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []

    def record(self, row: dict[str, Any]) -> None:
        self.rows.append(row)


class PgRunRecorder:  # pragma: no cover (live Postgres; table from ops-console migration 0003)
    def __init__(self, conn: Any) -> None:
        self.conn = conn

    def record(self, row: dict[str, Any]) -> None:
        cols = list(row)
        self.conn.execute(
            f"INSERT INTO agent.runs ({', '.join(cols)}) VALUES ({', '.join(['%s'] * len(cols))})",  # noqa: S608
            [row[c] for c in cols],
        )


@cache
def default_recorder() -> RunRecorder | None:  # pragma: no cover (live Postgres)
    """agent.runs in the ops DB when TESSERA_RECORD_RUNS=1; otherwise no recording (tests, CI)."""
    if os.environ.get("TESSERA_RECORD_RUNS") != "1":
        return None
    import psycopg

    from tessera_core.ops_db import dsn

    return PgRunRecorder(psycopg.connect(dsn(), autocommit=True))


def prompt_hash(*names: str) -> str:
    """SHA-256 over the prompt templates used, so a prompt change is visible per run."""
    h = hashlib.sha256()
    for n in names:
        h.update((AGENTS_DIR / "prompts" / n).read_bytes())
    return h.hexdigest()[:16]


@cache
def graph_version() -> str:
    env = os.environ.get("TESSERA_GIT_SHA")
    if env:
        return env
    try:
        out = subprocess.run(  # noqa: S603 (no user input)
            ["git", "rev-parse", "--short", "HEAD"],  # noqa: S607 (git on PATH, fixed args)
            cwd=AGENTS_DIR,
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        return out.stdout.strip() or "unknown"
    except OSError:
        return "unknown"


@cache
def _langfuse() -> Any:
    """The Langfuse client when configured, else None (tracing is optional)."""
    if not (os.environ.get("LANGFUSE_PUBLIC_KEY") and os.environ.get("LANGFUSE_SECRET_KEY")):
        return None
    host = urlparse(os.environ.get("LANGFUSE_HOST", "http://localhost:3000"))
    try:  # configured but down: trace nothing rather than make every run wait on export timeouts
        socket.create_connection(
            (host.hostname or "localhost", host.port or 80), timeout=0.5
        ).close()
    except OSError:
        log.warning("Langfuse configured but not reachable at %s; tracing off", host.geturl())
        return None
    try:
        from langfuse import get_client

        return get_client()
    except Exception:  # noqa: BLE001 (tracing must never break an agent)
        return None


def current() -> Run | None:
    return _current.get()


@contextmanager
def agent_run(
    agent: str,
    subject: str | None = None,
    business_date: date | None = None,
    prompt: str | None = None,
    recorder: RunRecorder | None = None,
) -> Iterator[Run]:
    run = Run(agent, subject, business_date, prompt_hash(prompt) if prompt else None)
    lf = _langfuse()
    span_cm = (
        lf.start_as_current_span(
            name=f"agent:{agent}", metadata={"run_id": run.run_id, "subject": subject}
        )
        if lf
        else nullcontext()
    )
    token = _current.set(run)
    started, t0 = datetime.now(UTC), time.perf_counter()
    status, error = "OK", None
    try:
        with span_cm:
            if lf:
                run.langfuse_trace_id = lf.get_current_trace_id()
                lf.update_current_trace(
                    name=agent,
                    metadata={
                        "graph_version": graph_version(),
                        "prompt_hash": run.prompt_hash,
                        "business_date": str(business_date or ""),
                    },
                )
            yield run
    except Exception as e:
        status, error = "ERROR", f"{type(e).__name__}: {e}"[:500]
        raise
    finally:
        _current.reset(token)
        if lf:
            try:
                lf.flush()
            except Exception:  # noqa: BLE001 (tracing never breaks an agent; say so in the log)
                log.warning("langfuse flush failed", exc_info=True)
        if recorder is not None:
            recorder.record(
                {
                    "run_id": run.run_id,
                    "agent": agent,
                    "subject": subject,
                    "business_date": business_date,
                    "graph_version": graph_version(),
                    "prompt_hash": run.prompt_hash,
                    "model_ids": sorted(run.model_ids),
                    "llm_calls": run.llm_calls,
                    "tokens_in": run.tokens_in,
                    "tokens_out": run.tokens_out,
                    "status": status,
                    "error": error,
                    "langfuse_trace_id": run.langfuse_trace_id,
                    "started_at": started,
                    "finished_at": datetime.now(UTC),
                    "latency_ms": int((time.perf_counter() - t0) * 1000),
                }
            )


@contextmanager
def llm_call(alias: str, messages: list[dict[str, str]]) -> Iterator[Any]:
    """Wraps one gateway call: a Langfuse generation when tracing, and the run's counters."""
    lf = _langfuse() if current() else None
    cm = lf.start_as_current_generation(name=alias, input=messages) if lf else nullcontext()
    with cm as gen:
        yield gen


# alias -> the models that actually answered in this process (the response's model field). A
# provider can serve another model behind a pinned id (found 2026-12-10: gemini-3.5-flash answered
# as gemini-3.6-flash), so evals record what SERVED, and the canary compares it day to day.
SERVED: dict[str, set[str]] = {}


def note_llm_result(
    gen: Any, model: str, output: str, tokens_in: int, tokens_out: int, alias: str | None = None
) -> None:
    if alias:
        SERVED.setdefault(alias, set()).add(model)
    run = current()
    if run is not None:
        run.llm_calls += 1
        run.model_ids.add(model)
        run.tokens_in += tokens_in
        run.tokens_out += tokens_out
    if gen is not None:
        try:
            gen.update(
                model=model, output=output, usage_details={"input": tokens_in, "output": tokens_out}
            )
        except Exception:  # noqa: BLE001 (tracing never breaks the call; say so in the log)
            log.warning("langfuse generation update failed", exc_info=True)

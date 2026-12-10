"""One trace from the MCP tool call to Trino, and logs that carry its id (P12 steps 8, 10, 11)."""

import asyncio
import io
import logging
from typing import Any

import pytest
from mcp.client.client import Client
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from test_mcp_server import MEERA, TABLES

from tessera_core import telemetry
from tessera_core.queries.backend import MemoryBackend, TrinoBackend
from tessera_core.queries.sql import query_data
from tessera_mcp.server import MemoryAuditor, build

EXPORTER = InMemorySpanExporter()


@pytest.fixture(autouse=True, scope="module")
def sdk() -> Any:
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(EXPORTER))
    trace.set_tracer_provider(provider)
    yield


@pytest.fixture(autouse=True)
def clear() -> None:
    EXPORTER.clear()


class FakeCursor:
    query_id = "20261207_0001_abcde"
    description = [("n",)]

    def __init__(self, log: list[str]) -> None:
        self.log = log

    def execute(self, sql: str, params: list[Any]) -> None:
        self.log.append(sql)

    def fetchall(self) -> list[list[Any]]:
        return [[3]]


def fake_trino(log: list[str]) -> TrinoBackend:
    b = TrinoBackend.__new__(TrinoBackend)
    b.conn = type("Conn", (), {"cursor": lambda self: FakeCursor(log)})()
    return b


def test_trace_spans_mcp_to_service_layer_and_audit_keeps_the_id() -> None:
    audit = MemoryAuditor()
    server = build(MEERA, MemoryBackend(TABLES), audit=audit)

    async def go() -> Any:
        async with Client(server) as c:
            return await c.call_tool(
                "get_nav",
                {"fund_id": "TSR-MASTER", "start_date": "2026-03-16", "end_date": "2026-03-16"},
            )

    assert not asyncio.run(go()).is_error
    spans = {s.name: s for s in EXPORTER.get_finished_spans()}
    tool, svc = spans["mcp.tool.get_nav"], spans["queries.get_nav"]
    assert (
        svc.context.trace_id == tool.context.trace_id
        and svc.parent is not None
        and svc.parent.span_id == tool.context.span_id
    )
    assert (
        tool.attributes["tessera.caller"] == "meera" and tool.attributes["tessera.status"] == "OK"
    )
    assert audit.rows[0]["trace_id"] == f"{tool.context.trace_id:032x}"  # audit row -> trace


def test_trino_query_span_tags_sql_and_records_query_id() -> None:
    sql_log: list[str] = []
    with telemetry.tracer.start_as_current_span("mcp.tool.list_breaks") as root:
        out = query_data(MEERA, fake_trino(sql_log), "SELECT count(*) AS n FROM agent_views.breaks")
    assert out["rows"] == [{"n": 3}]
    tid = f"{root.get_span_context().trace_id:032x}"
    spans = {s.name: s for s in EXPORTER.get_finished_spans()}
    assert sql_log[0].startswith(
        f"/* trace_id={tid} */ SELECT"
    )  # findable in system.runtime.queries
    q = spans["trino.query"]
    assert q.attributes["trino.query_id"] == "20261207_0001_abcde" and q.attributes["db.rows"] == 1
    assert q.context.trace_id == root.get_span_context().trace_id
    assert (
        spans["queries.query_data"].parent or root.get_span_context()
    ).span_id == root.get_span_context().span_id


def test_logs_carry_trace_id() -> None:
    out = io.StringIO()
    handler = logging.StreamHandler(out)
    handler.setFormatter(telemetry.JsonFormatter())
    log = logging.getLogger("tessera.test")
    log.addHandler(handler)
    log.setLevel(logging.INFO)
    with telemetry.tracer.start_as_current_span("work") as span:
        log.info("inside")
    log.info("outside")
    first, second = out.getvalue().splitlines()
    assert f'"trace_id": "{span.get_span_context().trace_id:032x}"' in first
    assert '"trace_id": null' in second


def test_log_records_go_to_otlp_with_the_trace_context() -> None:
    """L5c: Python logging -> OTel log records (-> collector -> Loki) carry trace and span id."""
    from opentelemetry.sdk.logs import LoggerProvider
    from opentelemetry.sdk.logs.export import InMemoryLogRecordExporter, SimpleLogRecordProcessor

    exported = InMemoryLogRecordExporter()
    provider = LoggerProvider()
    provider.add_log_record_processor(SimpleLogRecordProcessor(exported))
    log = logging.getLogger("tessera.test.otlp")
    log.addHandler(telemetry.OtelLogHandler(provider))
    log.setLevel(logging.INFO)
    with telemetry.tracer.start_as_current_span("work") as span:
        log.warning("inside %s", "a span")
    (rec,) = exported.get_finished_logs()
    assert rec.log_record.body == "inside a span" and rec.log_record.severity_text == "WARNING"
    assert rec.log_record.trace_id == span.get_span_context().trace_id

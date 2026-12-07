"""OpenTelemetry for Tessera's Python services (P12 §4, step 10; blueprint §14.1).

One trace_id follows a request: the MCP tool span -> the service-layer span -> the Trino query
(its SQL carries a /* trace_id=... */ comment and the span records Trino's query_id, so you can
jump from a slow trace to Trino's query and back; the same works on Athena with its execution id).
Logs are JSON lines carrying the current trace_id, so Loki lines link to the Tempo trace.
Code only uses the OTel API (a no-op until `setup` installs the SDK), so libraries and specs pay
nothing. Never put personal data, SQL parameter values or LLM prompts on spans.
"""

import functools
import json
import logging
import os
from collections.abc import Callable
from typing import Any, TypeVar

from opentelemetry import trace

F = TypeVar("F", bound=Callable[..., Any])
tracer = trace.get_tracer("tessera")


def trace_id_hex() -> str | None:
    ctx = trace.get_current_span().get_span_context()
    return f"{ctx.trace_id:032x}" if ctx.is_valid else None


def traced(name: str) -> Callable[[F], F]:
    """Wrap a function in a span named `name` (a child of whatever span is current)."""

    def wrap(fn: F) -> F:
        @functools.wraps(fn)
        def inner(*args: Any, **kwargs: Any) -> Any:
            with tracer.start_as_current_span(name):
                return fn(*args, **kwargs)

        return inner  # type: ignore[return-value]

    return wrap


def tag_sql(sql: str) -> str:
    """Prefix SQL with the trace id as a comment (visible in Trino's system.runtime.queries)."""
    tid = trace_id_hex()
    return f"/* trace_id={tid} */ {sql}" if tid else sql


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        return json.dumps(
            {
                "ts": self.formatTime(record),
                "level": record.levelname,
                "logger": record.name,
                "msg": record.getMessage(),
                "trace_id": trace_id_hex(),
            }
        )


def setup(
    service: str,
) -> None:  # pragma: no cover (process start-up; needs a collector to see data)
    """Install the SDK, exporting OTLP/HTTP to OTEL_EXPORTER_OTLP_ENDPOINT when it is set."""
    if not os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT"):
        return
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    provider = TracerProvider(resource=Resource.create({"service.name": service}))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    trace.set_tracer_provider(provider)

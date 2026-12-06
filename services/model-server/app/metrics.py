"""Prometheus metrics (P09 step 18; deep dive §10).

Buckets sit on the SLO thresholds (50, 60, 250 ms) so "below 50 ms" is exact, not interpolated.
With PROMETHEUS_MULTIPROC_DIR set, every Uvicorn worker writes its own files and /metrics merges
them: without it, each scrape would see one random worker.
"""

import time
from collections.abc import Iterator
from contextlib import contextmanager

from prometheus_client import Counter, Histogram

BUCKETS = (
    0.001,
    0.002,
    0.005,
    0.01,
    0.015,
    0.02,
    0.03,
    0.04,
    0.05,
    0.06,
    0.08,
    0.1,
    0.25,
    0.5,
    1.0,
)
LATENCY = Histogram(
    "model_server_request_seconds",
    "end-to-end server latency",
    ["model", "endpoint"],
    buckets=BUCKETS,
)
STAGE = Histogram(
    "model_server_stage_seconds", "latency per stage", ["model", "stage"], buckets=BUCKETS
)
REQUESTS = Counter(
    "model_server_requests_total", "predictions served", ["model", "served_by", "degraded"]
)
STAGES = ("feature_fetch", "transform", "inference", "serialisation")


@contextmanager
def stage(model: str, name: str) -> Iterator[None]:
    """Time one stage: a regression then points at the guilty stage, not just "48 ms total"."""
    started = time.perf_counter()
    try:
        yield
    finally:
        STAGE.labels(model, name).observe(time.perf_counter() - started)

"""Prometheus metrics (P09 deep dive §10). Buckets resolve the 50 ms p99 SLO."""

from prometheus_client import Counter, Histogram

LATENCY = Histogram(
    "model_server_request_seconds",
    "end-to-end prediction latency",
    ["model", "endpoint"],
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 1.0),
)
REQUESTS = Counter(
    "model_server_requests_total", "predictions served", ["model", "served_by", "degraded"]
)

"""Liveness, readiness and metrics (P09 API table)."""

import os

from fastapi import APIRouter, Response
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, generate_latest, multiprocess

from app.schemas import Problem
from app.state import STATE

router = APIRouter()


@router.get("/healthz", summary="Liveness: the process is running")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@router.get(
    "/readyz",
    summary="Readiness: every configured model is loaded, verified and warm",
    responses={503: {"model": Problem}},
)
async def readyz(response: Response) -> dict[str, object]:
    if not STATE.ready:
        response.status_code = 503
        return {"status": "loading", "models": sorted(STATE.models)}
    return {"status": "ready", "models": {n: m.version for n, m in sorted(STATE.models.items())}}


@router.get("/metrics", summary="Prometheus metrics", response_class=Response)
async def metrics() -> Response:
    """All workers merged when PROMETHEUS_MULTIPROC_DIR is set (multiprocess mode)."""
    if os.environ.get("PROMETHEUS_MULTIPROC_DIR"):
        registry = CollectorRegistry()
        multiprocess.MultiProcessCollector(registry)
        return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

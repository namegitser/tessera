"""The model server: FastAPI + ONNX Runtime, models by MLflow alias (P09).

    uvicorn app.main:app --port 8080        # MLFLOW_TRACKING_URI must point at the registry

Lifespan: resolve each configured model's alias, download and verify its artefacts (checksum,
signature, golden predictions = warm-up), then flip readiness. /readyz is 503 until then, so a
load balancer never sends traffic to a pod that would answer with an unverified model.
"""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, ORJSONResponse
from starlette.exceptions import HTTPException

from app import shadow
from app.api import health
from app.api.v1 import routes
from app.inference_log import InferenceLogger
from app.lifecycle import poll_forever, poll_once
from app.settings import Settings
from app.state import STATE


def load_all(settings: Settings) -> None:
    """Startup = the first poll: verified load + warm-up, then readiness."""
    for name, outcome in poll_once(STATE, settings, datetime.now(UTC)).items():
        print(f"model-server: {name}: {outcome}")


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    """Uvicorn turns SIGTERM into this shutdown: readiness drops first (the load balancer stops
    sending), in-flight requests finish, then the inference log is flushed, or the last seconds of
    predictions would be lost (P09 §14)."""
    settings = Settings()
    STATE.logger = InferenceLogger(settings.kafka_bootstrap, settings.schema_registry_url)
    load_all(settings)
    tasks = [asyncio.create_task(poll_forever(settings)), asyncio.create_task(shadow.worker())]
    yield
    STATE.ready = False
    for t in tasks:
        t.cancel()
    left = STATE.logger.flush(10.0)
    print(f"model-server: shutdown, {left} inference-log records undelivered")


app = FastAPI(
    title="Tessera model server",
    version="1.0.0",
    default_response_class=ORJSONResponse,
    lifespan=lifespan,
)
app.include_router(health.router)
app.include_router(routes.router)


def _problem(
    status: int, title: str, detail: str, headers: dict[str, str] | None = None
) -> JSONResponse:
    return JSONResponse(
        {"type": "about:blank", "title": title, "status": status, "detail": detail},
        status_code=status,
        media_type="application/problem+json",
        headers=headers,
    )


@app.exception_handler(HTTPException)
async def http_problem(_: Request, exc: HTTPException) -> JSONResponse:
    """Starlette's base class: also catches framework errors such as an unparseable body (400)."""
    # keep the exception's headers: a 405 must say which methods are allowed (Allow)
    return _problem(exc.status_code, "request failed", str(exc.detail), exc.headers)


@app.exception_handler(RequestValidationError)
async def validation_problem(_: Request, exc: RequestValidationError) -> JSONResponse:
    return _problem(422, "invalid request", str(exc.errors()[:3]))

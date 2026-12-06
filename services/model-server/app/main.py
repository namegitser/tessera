"""The model server: FastAPI + ONNX Runtime, models by MLflow alias (P09).

    uvicorn app.main:app --port 8080        # MLFLOW_TRACKING_URI must point at the registry

Lifespan: resolve each configured model's alias, download and verify its artefacts (checksum,
signature, golden predictions = warm-up), then flip readiness. /readyz is 503 until then, so a
load balancer never sends traffic to a pod that would answer with an unverified model.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, ORJSONResponse
from starlette.exceptions import HTTPException

from app import registry
from app.api import health
from app.api.v1 import routes
from app.settings import Settings
from app.state import STATE


def load_all(settings: Settings) -> None:
    for name in settings.models:
        try:
            STATE.models[name] = registry.load(
                name, registry.resolve(name, settings.alias), settings.cache_dir
            )
        except Exception as exc:  # noqa: BLE001 (a model without a champion is simply not served)
            print(f"model-server: {name} not loaded: {exc}")
    STATE.ready = bool(STATE.models)


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    load_all(Settings())
    yield
    STATE.ready = False  # draining: stop advertising readiness first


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

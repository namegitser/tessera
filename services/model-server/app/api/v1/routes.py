"""/v1 model endpoints (P09 API table; deep dive §4).

Prediction endpoints are `async def` and call ONNX Runtime inline: each worker's event loop runs
one inference at a time (~1 ms), i.e. one core per worker, so threads never oversubscribe the CPU
quota (§3). /explain is slower and runs in a single-thread executor so it cannot stall the loop.
"""

import asyncio
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from typing import Annotated
from uuid import UUID

import numpy as np
from fastapi import APIRouter, Body, HTTPException, Path

from app import registry, runtime, shadow
from app.features import enrich, vector
from app.inference_log import POD
from app.metrics import LATENCY, REQUESTS, stage
from app.resilience import CircuitBreaker, LoadShedder
from app.routing import route
from app.schemas import (
    BatchRequest,
    BatchResponse,
    BreakPayload,
    Contribution,
    Entity,
    ExplainResponse,
    ModelInfo,
    ModelList,
    PredictRequest,
    PredictResponse,
    Problem,
)
from app.settings import settings
from app.state import STATE

router = APIRouter(prefix="/v1")
EXPLAIN_POOL = ThreadPoolExecutor(max_workers=1, thread_name_prefix="explain")
ENTITY_OF = {"break-classifier": "break", "price-anomaly": "price"}
PROBLEM = {
    "model": Problem,
    "content": {"application/problem+json": {"schema": {"$ref": "#/components/schemas/Problem"}}},
}
ERRORS: dict[int | str, dict[str, object]] = {
    400: PROBLEM,
    404: PROBLEM,
    409: PROBLEM,
    422: PROBLEM,
    503: PROBLEM,  # shed (Retry-After) or no model left to answer
}
SHEDDER = LoadShedder(settings().max_in_flight)
BREAKER = CircuitBreaker()
ModelName = Annotated[str, Path(pattern=r"^[a-z][a-z0-9-]{0,63}$")]


def _info(m: registry.LoadedModel) -> ModelInfo:
    prev = STATE.previous.get(m.name)
    return ModelInfo(
        name=m.name,
        version=m.version,
        aliases=m.aliases,
        feature_set_version=m.feature_set_version,
        kind=m.kind,
        training_snapshot_ids=m.snapshot_ids,
        metrics=m.metrics,
        loaded_at=m.loaded_at,
        previous_version=prev[0].version if prev else None,
    )


def _model(name: str, pinned: int | None) -> registry.LoadedModel:
    champion = STATE.models.get(name)
    if champion is None:
        raise HTTPException(404, f"model {name} is not served")
    if pinned is None or pinned == champion.version:
        return champion
    key = (name, pinned)
    if key not in STATE.pinned:  # audits and replays: load that exact version once, verified
        try:
            STATE.pinned[key] = registry.load(
                name, registry.resolve(name, "", pinned), settings().cache_dir
            )
        except Exception as exc:  # noqa: BLE001 (unknown or invalid version: a client error)
            raise HTTPException(404, f"{name} version {pinned} cannot be served: {exc}") from exc
    return STATE.pinned[key]


def _check(m: registry.LoadedModel, entity: Entity) -> None:
    if ENTITY_OF.get(m.name, entity.kind) != entity.kind:
        raise HTTPException(
            422, f"{m.name} scores '{ENTITY_OF[m.name]}' entities, not '{entity.kind}'"
        )


def _entity_id(entity: Entity) -> str:
    return entity.break_id if isinstance(entity, BreakPayload) else entity.security_id


def _outputs(m: registry.LoadedModel, out: np.ndarray) -> tuple[str, dict[str, float]]:
    if m.kind == "anomaly":
        return ("SUSPECT" if float(out[0]) > 0.6 else "OK"), {"anomaly_score": float(out[0])}
    classes = m.signature["classes"]
    return classes[int(np.argmax(out))], {c: float(p) for c, p in zip(classes, out, strict=True)}


def _score(
    m: registry.LoadedModel, champion: registry.LoadedModel, x: np.ndarray
) -> tuple[np.ndarray, str]:
    """The chosen model behind its circuit breaker; on failure or an open breaker, the champion's
    fallback (logistic baseline). No fallback either: 503, never a wrong answer."""
    key = f"{m.name}:{m.version}"
    if BREAKER.allow(key):
        try:
            out = runtime.run(m.session, x, m.kind)
            BREAKER.success(key)
            return out, "champion" if m is champion else "challenger"
        except Exception:  # noqa: BLE001 (any runtime failure counts towards the breaker)
            BREAKER.failure(key)
    if champion.fallback is not None:
        return runtime.run(champion.fallback, x, champion.kind), "fallback"
    raise HTTPException(503, f"{m.name} unavailable and has no fallback")


def _log(
    m: registry.LoadedModel,
    role: str,
    request_id: UUID,
    entity: Entity,
    x: np.ndarray,
    missing: list[str],
    out: np.ndarray,
    degraded: bool,
    latency_ms: float,
) -> None:
    if STATE.logger is None:
        return
    prediction, probs = _outputs(m, out)
    STATE.logger.log(
        {
            "request_id": str(request_id),
            "event_time": datetime.now(UTC),
            "api_version": "v1",
            "model_name": m.name,
            "model_version": m.version,
            "feature_set_version": m.feature_set_version,
            "role": role,
            "entity_id": _entity_id(entity),
            "features": {n: float(v) for n, v in zip(m.signature["features"], x, strict=True)},
            "defaulted_features": missing,
            "prediction": prediction,
            "probabilities": probs,
            "latency_ms": latency_ms,
            "stage_ms": {"total": latency_ms},
            "degraded": degraded,
            "pod": POD,
            "caller": None,
        }
    )


def _after_response(
    name: str,
    served: registry.LoadedModel,
    request_id: UUID,
    entity: Entity,
    x: np.ndarray,
    missing: list[str],
    degraded: bool,
) -> None:
    """Paired scoring (the challenger stage scores the model that did not serve) and shadow
    scoring, on the same vector, after the response: bounded queue, dropped when full."""
    others = [(role.upper(), m) for role, m in STATE.roles.get(name, {}).items() if m is not served]
    if served is not STATE.models.get(name) and name in STATE.models:
        others.append(("CHAMPION", STATE.models[name]))
    for role, m in others:

        def job(m: registry.LoadedModel = m, role: str = role) -> None:
            t = time.perf_counter()
            out = runtime.run(m.session, x.reshape(1, -1), m.kind)[0]
            _log(
                m,
                role,
                request_id,
                entity,
                x,
                missing,
                out,
                degraded,
                (time.perf_counter() - t) * 1000,
            )

        shadow.submit(job)


def _response(
    m: registry.LoadedModel,
    request_id: UUID,
    out: np.ndarray,
    degraded: bool,
    started: float,
    served_by: str,
) -> PredictResponse:
    prediction, probs = _outputs(m, out)
    REQUESTS.labels(m.name, served_by, str(degraded).lower()).inc()
    return PredictResponse(
        request_id=request_id,
        model_name=m.name,
        model_version=m.version,
        feature_set_version=m.feature_set_version,
        prediction=prediction,
        probabilities=probs,
        served_by=served_by,
        degraded=degraded,  # type: ignore[arg-type]
        latency_ms=round((time.perf_counter() - started) * 1000, 3),
    )


def _choose(
    name: str, champion: registry.LoadedModel, entity: Entity, pinned: int | None
) -> registry.LoadedModel:
    challenger = STATE.roles.get(name, {}).get("challenger")
    if pinned is not None or challenger is None:
        return champion
    s = settings()
    return (
        challenger
        if route(_entity_id(entity), s.challenger_salt, s.challenger_pct) == "challenger"
        else champion
    )


def _shed() -> None:
    if not SHEDDER.try_enter():
        raise HTTPException(503, "overloaded: retry shortly", headers={"Retry-After": "1"})


@router.get("/models", response_model=ModelList, summary="Served models, versions and aliases")
async def list_models() -> ModelList:
    return ModelList(models=[_info(m) for _, m in sorted(STATE.models.items())])


@router.get("/models/{name}", response_model=ModelInfo, responses=ERRORS, summary="Model metadata")
async def model_info(name: ModelName) -> ModelInfo:
    return _info(_model(name, None))


@router.post(
    "/models/{name}/predict",
    response_model=PredictResponse,
    responses=ERRORS,
    summary="Score one entity",
)
async def predict(name: ModelName, req: Annotated[PredictRequest, Body()]) -> PredictResponse:
    started = time.perf_counter()
    _shed()
    try:
        champion = _model(name, req.model_version)
        _check(champion, req.entity)
        with stage(name, "feature_fetch"):
            (entity,), stale = await enrich([req.entity], settings())
        with stage(name, "transform"):
            x, missing = vector(entity, champion.feature_set_version)
        degraded = bool(missing) or bool(stale)
        m = _choose(name, champion, entity, req.model_version)
        with stage(name, "inference"):
            out, served_by = _score(m, champion, x.reshape(1, -1))
        latency = time.perf_counter() - started
        LATENCY.labels(name, "predict").observe(latency)
        role = "FALLBACK" if served_by == "fallback" else served_by.upper()
        _log(m, role, req.request_id, entity, x, missing, out[0], degraded, latency * 1000)
        _after_response(name, m, req.request_id, entity, x, missing, degraded)
        with stage(name, "serialisation"):
            return _response(m, req.request_id, out[0], degraded, started, served_by)
    finally:
        SHEDDER.leave()


@router.post(
    "/models/{name}/predict:batch",
    response_model=BatchResponse,
    responses=ERRORS,
    summary="Score up to 1,000 entities",
)
async def predict_batch(name: ModelName, req: Annotated[BatchRequest, Body()]) -> BatchResponse:
    """Champion only (a batch is one caller's job, not a routing experiment); every item logged."""
    started = time.perf_counter()
    _shed()
    try:
        m = _model(name, req.model_version)
        for e in req.items:
            _check(m, e)
        items, stale = await enrich(list(req.items), settings())
        vectors = [vector(e, m.feature_set_version) for e in items]
        out, served_by = _score(m, m, np.stack([v for v, _ in vectors]))
        latency = time.perf_counter() - started
        LATENCY.labels(name, "predict_batch").observe(latency)
        role = "FALLBACK" if served_by == "fallback" else "CHAMPION"
        results = []
        for i, (x, miss) in enumerate(vectors):
            degraded = bool(miss) or i in stale
            _log(m, role, req.request_id, items[i], x, miss, out[i], degraded, latency * 1000)
            results.append(_response(m, req.request_id, out[i], degraded, started, served_by))
        return BatchResponse(
            request_id=req.request_id, model_name=m.name, model_version=m.version, results=results
        )
    finally:
        SHEDDER.leave()


def _explain(m: registry.LoadedModel, x: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    import xgboost as xgb

    booster = xgb.Booster()
    booster.load_model(str(m.booster_path))
    dm = xgb.DMatrix(x.reshape(1, -1))
    return booster.predict(dm, pred_contribs=True)[0], booster.predict(dm, output_margin=True)[0]


@router.post(
    "/models/{name}/explain",
    response_model=ExplainResponse,
    responses=ERRORS,
    summary="TreeSHAP contributions for one prediction (log-odds of the predicted class)",
)
async def explain(name: ModelName, req: Annotated[PredictRequest, Body()]) -> ExplainResponse:
    started = time.perf_counter()
    m = _model(name, req.model_version)
    _check(m, req.entity)
    if m.booster_path is None or not isinstance(req.entity, BreakPayload):
        raise HTTPException(409, f"{name} has no tree booster to explain")
    x, _ = vector(req.entity, m.feature_set_version)
    contribs, margins = await asyncio.get_running_loop().run_in_executor(
        EXPLAIN_POOL, _explain, m, x
    )
    cls = int(np.argmax(margins))
    phi = contribs[cls]
    names = m.signature["features"]
    order = np.argsort(-np.abs(phi[:-1]))
    LATENCY.labels(name, "explain").observe(time.perf_counter() - started)
    return ExplainResponse(
        request_id=req.request_id,
        model_name=m.name,
        model_version=m.version,
        predicted_class=m.signature["classes"][cls],
        bias=float(phi[-1]),
        margin=float(margins[cls]),
        contributions=[
            Contribution(
                feature=names[i], value=None if np.isnan(x[i]) else float(x[i]), shap=float(phi[i])
            )
            for i in order
        ],
    )

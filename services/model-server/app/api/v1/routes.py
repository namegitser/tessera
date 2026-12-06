"""/v1 model endpoints (P09 API table; deep dive §4).

Prediction endpoints are `async def` and call ONNX Runtime inline: each worker's event loop runs
one inference at a time (~1 ms), i.e. one core per worker, so threads never oversubscribe the CPU
quota (§3). /explain is slower and runs in a single-thread executor so it cannot stall the loop.
"""

import asyncio
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Annotated
from uuid import UUID

import numpy as np
from fastapi import APIRouter, Body, HTTPException, Path

from app import registry, runtime
from app.features import enrich, vector
from app.metrics import LATENCY, REQUESTS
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
from app.settings import Settings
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
}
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
                name, registry.resolve(name, "", pinned), Settings().cache_dir
            )
        except Exception as exc:  # noqa: BLE001 (unknown or invalid version: a client error)
            raise HTTPException(404, f"{name} version {pinned} cannot be served: {exc}") from exc
    return STATE.pinned[key]


def _check(m: registry.LoadedModel, entity: Entity) -> None:
    if ENTITY_OF.get(m.name, entity.kind) != entity.kind:
        raise HTTPException(
            422, f"{m.name} scores '{ENTITY_OF[m.name]}' entities, not '{entity.kind}'"
        )


def _response(
    m: registry.LoadedModel, request_id: UUID, out: np.ndarray, degraded: bool, started: float
) -> PredictResponse:
    classes = m.signature["classes"]
    if m.kind == "anomaly":
        probs = {"anomaly_score": float(out[0])}
        prediction = "SUSPECT" if float(out[0]) > 0.6 else "OK"  # ranking is the batch job's job
    else:
        probs = {c: float(p) for c, p in zip(classes, out, strict=True)}
        prediction = classes[int(np.argmax(out))]
    REQUESTS.labels(m.name, "champion", str(degraded).lower()).inc()
    return PredictResponse(
        request_id=request_id,
        model_name=m.name,
        model_version=m.version,
        feature_set_version=m.feature_set_version,
        prediction=prediction,
        probabilities=probs,
        served_by="champion",
        degraded=degraded,
        latency_ms=round((time.perf_counter() - started) * 1000, 3),
    )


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
    m = _model(name, req.model_version)
    _check(m, req.entity)
    (entity,) = await enrich([req.entity], Settings())
    x, missing = vector(entity, m.feature_set_version)
    out = runtime.run(m.session, x.reshape(1, -1), m.kind)[0]
    LATENCY.labels(name, "predict").observe(time.perf_counter() - started)
    return _response(m, req.request_id, out, bool(missing), started)


@router.post(
    "/models/{name}/predict:batch",
    response_model=BatchResponse,
    responses=ERRORS,
    summary="Score up to 1,000 entities",
)
async def predict_batch(name: ModelName, req: Annotated[BatchRequest, Body()]) -> BatchResponse:
    started = time.perf_counter()
    m = _model(name, req.model_version)
    for e in req.items:
        _check(m, e)
    items = await enrich(list(req.items), Settings())
    vectors = [vector(e, m.feature_set_version) for e in items]
    out = runtime.run(m.session, np.stack([v for v, _ in vectors]), m.kind)
    LATENCY.labels(name, "predict_batch").observe(time.perf_counter() - started)
    results = [
        _response(m, req.request_id, out[i], bool(miss), started)
        for i, (_, miss) in enumerate(vectors)
    ]
    return BatchResponse(
        request_id=req.request_id, model_name=m.name, model_version=m.version, results=results
    )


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

"""Hot reload (P09 step 8; deep dive §5; blueprint §8.7.3).

Every 60 s each worker resolves its models' alias. A new version is downloaded and verified
(checksum, signature, golden predictions), warmed with 200 requests, then swapped in with ONE
reference assignment: a request reads the slot once and finishes on the version it started with.
The old version stays loaded 15 minutes for instant rollback. A failed load changes nothing (it
never half-loads) and is not retried until the alias moves again. At most three versions of a
model are held (champion, previous, a pinned or challenger one): a fourth is refused and counted.
"""

import asyncio
from datetime import UTC, datetime, timedelta

import numpy as np
from prometheus_client import Counter, Gauge

from app import registry, runtime
from app.settings import Settings
from app.state import STATE, ServingState

POLL_SECONDS = 60
ROLLBACK_WINDOW = timedelta(minutes=15)
MAX_VERSIONS = 3
WARMUP_REQUESTS = 200
LOAD_FAILED = Counter(
    "model_server_load_failed_total", "versions rejected on load", ["model", "version"]
)
LOAD_REFUSED = Counter(
    "model_server_load_refused_total", "loads refused by the memory budget", ["model"]
)
SERVED = Gauge("model_server_served_version", "version answering as champion", ["model"])


def _held(state: ServingState, name: str) -> int:
    pinned = sum(n == name for n, _ in state.pinned)
    return (
        (name in state.models) + (name in state.previous) + pinned + len(state.roles.get(name, {}))
    )


def warm_up(model: registry.LoadedModel) -> None:
    """200 single-row runs: the first real request should not pay first-call costs."""
    x = np.zeros((1, len(model.signature["features"])), dtype=np.float32)
    for _ in range(WARMUP_REQUESTS):
        runtime.run(model.session, x, model.kind)


def poll_once(state: ServingState, settings: Settings, now: datetime) -> dict[str, str]:
    report = {}
    for name, (_, expires) in list(state.previous.items()):
        if now >= expires:
            del state.previous[name]  # rollback window over: let the old session go
    for name in settings.models:
        try:
            version = registry.resolve(name, settings.alias)
        except Exception as exc:  # noqa: BLE001 (no alias yet: nothing to serve, said plainly)
            report[name] = f"no {settings.alias}: {str(exc).splitlines()[0][:80]}"
            continue
        current = state.models.get(name)
        if (current and current.version == version) or state.failed.get(name) == version:
            report[name] = "unchanged"
            continue
        if _held(state, name) >= MAX_VERSIONS:
            LOAD_REFUSED.labels(name).inc()
            report[name] = f"refused v{version}: {MAX_VERSIONS} versions already held"
            continue
        try:
            new = registry.load(name, version, settings.cache_dir)
            warm_up(new)
        except Exception as exc:  # noqa: BLE001 (any failed check keeps the current version)
            LOAD_FAILED.labels(name, str(version)).inc()
            state.failed[name] = version
            report[name] = f"rejected v{version}: {exc}"
            continue
        state.models[name] = new  # the atomic swap: one reference assignment
        SERVED.labels(name).set(version)
        if current is None:
            report[name] = f"loaded v{version}"
        else:
            state.previous[name] = (current, now + ROLLBACK_WINDOW)
            report[name] = f"swapped v{current.version} -> v{version}"
    for name in settings.models:  # challenger and shadow aliases (optional; P09 §9)
        for role in ("challenger", "shadow"):
            report |= _poll_role(state, settings, name, role)
    state.ready = bool(state.models)
    return report


def _poll_role(state: ServingState, settings: Settings, name: str, role: str) -> dict[str, str]:
    slots = state.roles.setdefault(name, {})
    try:
        version = registry.resolve(name, role)
    except Exception:  # noqa: BLE001 (no such alias: the stage is not running)
        if slots.pop(role, None) is not None:
            return {f"{name}@{role}": "removed"}
        return {}
    if role in slots and slots[role].version == version:
        return {}
    if _held(state, name) - (role in slots) >= MAX_VERSIONS:
        LOAD_REFUSED.labels(name).inc()
        return {f"{name}@{role}": f"refused v{version}: {MAX_VERSIONS} versions already held"}
    try:
        model = registry.load(name, version, settings.cache_dir)
        warm_up(model)
    except Exception as exc:  # noqa: BLE001
        LOAD_FAILED.labels(name, str(version)).inc()
        return {f"{name}@{role}": f"rejected v{version}: {exc}"}
    slots[role] = model
    return {f"{name}@{role}": f"loaded v{version}"}


async def poll_forever(settings: Settings) -> None:
    """Background task of each worker. Loading is blocking work, so it runs in a thread."""
    while True:
        await asyncio.sleep(POLL_SECONDS)
        report = await asyncio.to_thread(poll_once, STATE, settings, datetime.now(UTC))
        changed = {k: v for k, v in report.items() if v != "unchanged"}
        if changed:
            print(f"model-server lifecycle: {changed}")

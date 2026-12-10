"""Degrade, don't fail (P09 step 16; deep dive §14).

- CircuitBreaker: after `threshold` failures within `window`, the model is skipped for `cooldown`
  (requests go straight to the fallback instead of failing slowly one by one).
- LoadShedder: at most `limit` requests in flight per worker; beyond it, 503 + Retry-After at once,
  because queueing past capacity only turns every request into a timeout.
- LastKnown: the last online feature values per entity, used when the store is down (flagged).
"""

import time
from collections import OrderedDict, deque
from typing import Any

from prometheus_client import Counter

SHED = Counter("model_server_shed_total", "requests refused by the load shedder")
TRIPPED = Counter("model_server_breaker_open_total", "circuit breaker openings", ["model"])


class CircuitBreaker:
    def __init__(
        self, threshold: int = 5, window_s: float = 30.0, cooldown_s: float = 30.0
    ) -> None:
        self.threshold, self.window_s, self.cooldown_s = threshold, window_s, cooldown_s
        self.failures: dict[str, deque[float]] = {}
        self.open_until: dict[str, float] = {}

    def allow(self, model: str, now: float | None = None) -> bool:
        return (now or time.monotonic()) >= self.open_until.get(model, 0.0)

    def failure(self, model: str, now: float | None = None) -> None:
        t = now or time.monotonic()
        recent = self.failures.setdefault(model, deque())
        recent.append(t)
        while recent and recent[0] < t - self.window_s:
            recent.popleft()
        if len(recent) >= self.threshold:
            self.open_until[model] = t + self.cooldown_s
            recent.clear()
            TRIPPED.labels(model).inc()

    def success(self, model: str) -> None:
        self.failures.pop(model, None)


class LoadShedder:
    def __init__(self, limit: int) -> None:
        self.limit, self.in_flight = limit, 0

    def try_enter(self) -> bool:
        if self.in_flight >= self.limit:
            SHED.inc()
            return False
        self.in_flight += 1
        return True

    def leave(self) -> None:
        self.in_flight -= 1


class LastKnown:
    """A small LRU of the last online feature values per entity id."""

    def __init__(self, size: int = 10_000) -> None:
        self.size, self.values = size, OrderedDict[str, dict[str, Any]]()

    def put(self, entity_id: str, features: dict[str, Any]) -> None:
        self.values[entity_id] = features
        self.values.move_to_end(entity_id)
        while len(self.values) > self.size:
            self.values.popitem(last=False)

    def get(self, entity_id: str) -> dict[str, Any]:
        return self.values.get(entity_id, {})

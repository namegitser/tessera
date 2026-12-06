"""What the process is serving right now (one per worker)."""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from app.registry import LoadedModel


@dataclass
class ServingState:
    models: dict[str, LoadedModel] = field(default_factory=dict)  # name -> champion
    pinned: dict[tuple[str, int], LoadedModel] = field(default_factory=dict)  # audit/replay pins
    previous: dict[str, tuple[LoadedModel, datetime]] = field(
        default_factory=dict
    )  # rollback, expiry
    failed: dict[str, int] = field(default_factory=dict)  # a rejected version is not retried
    roles: dict[str, dict[str, LoadedModel]] = field(
        default_factory=dict
    )  # name -> challenger/shadow
    logger: Any = None  # InferenceLogger, set at startup
    ready: bool = False


STATE = ServingState()

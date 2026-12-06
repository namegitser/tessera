"""What the process is serving right now (one per worker)."""

from dataclasses import dataclass, field

from app.registry import LoadedModel


@dataclass
class ServingState:
    models: dict[str, LoadedModel] = field(default_factory=dict)  # name -> champion
    pinned: dict[tuple[str, int], LoadedModel] = field(default_factory=dict)  # audit/replay pins
    ready: bool = False


STATE = ServingState()

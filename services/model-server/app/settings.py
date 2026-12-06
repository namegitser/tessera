"""Model-server settings (environment variables prefixed TESSERA_MS_)."""

from functools import cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="TESSERA_MS_")

    models: list[str] = ["break-classifier", "price-anomaly"]
    alias: str = "champion"
    cache_dir: str = "/tmp/tessera-model-cache"  # noqa: S108 (downloaded artefacts, re-verified)
    max_batch: int = 1000  # §8.7.2
    feature_server_url: str | None = (
        None  # Feast `feast serve` (make feast-serve: http://localhost:6566)
    )
    feature_budget_ms: float = 20.0
    challenger_salt: str = "exp-1"  # per experiment: each challenger gets a fresh, independent 10%
    challenger_pct: int = 10
    max_in_flight: int = 64  # per worker; beyond it 503 + Retry-After (load shedding)
    kafka_bootstrap: str | None = None  # ml.inference_log.v1; unset = counted no-op
    schema_registry_url: str | None = (
        None  # §6: an online read that takes longer degrades, never blocks
    )


@cache
def settings() -> Settings:
    """Parsed once per worker. Building Settings() reads and validates the environment, ~1 ms
    that the request path paid on every call before (found by the stage histograms, P09 step 20)."""
    return Settings()

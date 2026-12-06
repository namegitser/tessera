"""Model-server settings (environment variables prefixed TESSERA_MS_)."""

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="TESSERA_MS_")

    models: list[str] = ["break-classifier", "price-anomaly"]
    alias: str = "champion"
    cache_dir: str = "/tmp/tessera-model-cache"  # noqa: S108 (downloaded artefacts, re-verified)
    max_batch: int = 1000  # §8.7.2

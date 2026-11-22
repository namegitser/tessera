"""Twelve-factor settings: every value comes from TESSERA_* environment variables or .env.

Precedence (pydantic-settings): constructor arguments > environment > .env file > defaults.
Secrets are SecretStr: they print as '**********'; call .get_secret_value() only where used.
"""

from typing import Literal

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="TESSERA_", env_file=".env", extra="ignore")

    env: Literal["local", "ci", "dev", "staging", "prod"] = "local"
    s3_endpoint: str = "http://localhost:8333"  # SeaweedFS locally; real S3 in AWS
    s3_access_key: SecretStr
    s3_secret_key: SecretStr
    s3_region: str = "us-east-1"  # MinIO ignores it; the AWS SDK requires one
    iceberg_rest_uri: str = "http://localhost:8181"
    kafka_bootstrap: str = "localhost:9092"
    schema_registry_url: str = "http://localhost:8081"
    pg_dsn: SecretStr
    spark_iceberg_packages: str  # pinned Maven coordinates, set in .env.example

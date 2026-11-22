"""Spec for tessera_core.settings: twelve-factor config (blueprint §2.4, P00 deep dive §7)."""

import pytest
from pydantic import ValidationError

from tessera_core.settings import Settings

REQUIRED = {
    "s3_access_key": "tessera",
    "s3_secret_key": "supersecret",  # pragma: allowlist secret  (fake value for the test)
    "pg_dsn": "postgresql://tessera:supersecret@localhost:5432/tessera",  # pragma: allowlist secret
    "spark_iceberg_packages": "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.1",
}


@pytest.fixture(autouse=True)
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests must not see the developer's real TESSERA_* variables."""
    import os

    for key in list(os.environ):
        if key.startswith("TESSERA_"):
            monkeypatch.delenv(key)


def test_missing_required_fails() -> None:
    values = {k: v for k, v in REQUIRED.items() if k != "pg_dsn"}
    with pytest.raises(ValidationError):
        Settings(_env_file=None, **values)  # type: ignore[call-arg]


def test_secret_masked() -> None:
    s = Settings(_env_file=None, **REQUIRED)  # type: ignore[call-arg]
    assert "supersecret" not in repr(s)
    assert "supersecret" not in str(s)
    assert s.s3_secret_key.get_secret_value() == "supersecret"


def test_reads_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for key, value in REQUIRED.items():
        monkeypatch.setenv(f"TESSERA_{key.upper()}", value)
    monkeypatch.setenv("TESSERA_KAFKA_BOOTSTRAP", "kafka:29092")
    s = Settings(_env_file=None)  # type: ignore[call-arg]
    assert s.kafka_bootstrap == "kafka:29092"
    assert s.env == "local"

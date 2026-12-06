"""Ops database access and migrations (Alembic, run programmatically at startup and in tests)."""

import os
from pathlib import Path

from alembic import command
from alembic.config import Config


def dsn() -> str:
    if "TESSERA_OPS_DSN" in os.environ:
        return os.environ["TESSERA_OPS_DSN"]
    return f"postgresql://ops:{os.environ['TESSERA_PG_OPS_PASSWORD']}@localhost:5432/ops"


def migrate(url: str) -> None:
    cfg = Config()
    cfg.set_main_option("script_location", str(Path(__file__).with_name("migrations")))
    cfg.set_main_option("sqlalchemy.url", url.replace("postgresql://", "postgresql+psycopg://", 1))
    command.upgrade(cfg, "head")

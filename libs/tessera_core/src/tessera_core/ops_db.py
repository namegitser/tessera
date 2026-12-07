"""The ops Postgres DSN (security, audit, agent_knowledge): TESSERA_OPS_DSN, else from .env."""

import os
from pathlib import Path

REPO = Path(__file__).resolve().parents[4]


def dsn() -> str:
    if "TESSERA_OPS_DSN" in os.environ:
        return os.environ["TESSERA_OPS_DSN"]
    from dotenv import dotenv_values

    pw = os.environ.get("TESSERA_PG_OPS_PASSWORD") or dotenv_values(REPO / ".env").get(
        "TESSERA_PG_OPS_PASSWORD"
    )
    return f"postgresql://ops:{pw}@localhost:5432/ops"

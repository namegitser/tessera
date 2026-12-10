"""Sync Keycloak realm roles into security.user_roles (P11 step 3).

    make sync-roles

Identity (who you are, which roles you hold) lives in Keycloak; what a role may see lives in
security.role_grants. This job copies the user -> role memberships across, keyed by username
(the same key Trino and the MCP server use). It replaces the table's contents in one
transaction, so a role removed in Keycloak stops granting access at the next sync, and a reader
never sees a half-synced table. Idempotent: running it twice gives the same rows.
"""

import os
from typing import Any

import httpx

from tessera_core import entitlements

KC = os.environ.get("TESSERA_KEYCLOAK_URL", "http://localhost:8180")


def desired_roles(admin_password: str, realm: str = "tessera") -> set[tuple[str, str]]:
    token = httpx.post(
        f"{KC}/realms/master/protocol/openid-connect/token",
        data={"grant_type": "password", "client_id": "admin-cli", "username": "admin",
              "password": admin_password},
        timeout=10,
    ).raise_for_status().json()["access_token"]  # fmt: skip
    h = {"Authorization": f"Bearer {token}"}
    users = httpx.get(f"{KC}/admin/realms/{realm}/users", headers=h, timeout=10).json()
    pairs = set()
    for u in users:
        mapped = httpx.get(
            f"{KC}/admin/realms/{realm}/users/{u['id']}/role-mappings/realm", headers=h, timeout=10
        ).json()
        pairs |= {(u["username"], r["name"]) for r in mapped}
    return pairs


def sync(conn: Any, pairs: set[tuple[str, str]]) -> int:
    """Only roles that have grants are kept (Keycloak's default roles grant nothing here)."""
    entitlements.seed(conn)  # tables exist (and the dev seed users, replaced just below)
    with conn.transaction():
        granted = {r[0] for r in conn.execute("SELECT DISTINCT role FROM security.role_grants")}
        keep = sorted(p for p in pairs if p[1] in granted)
        conn.execute("DELETE FROM security.user_roles")
        for sub, role in keep:
            conn.execute(
                "INSERT INTO security.user_roles (user_sub, role) VALUES (%s, %s)", (sub, role)
            )
    return len(keep)


def main() -> None:  # pragma: no cover (live Keycloak + Postgres)
    import psycopg
    from dotenv import dotenv_values

    from tessera_mcp.server import REPO, _ops_dsn

    env = dotenv_values(REPO / ".env")
    pw = os.environ.get("TESSERA_KC_ADMIN_PASSWORD") or env.get("TESSERA_KC_ADMIN_PASSWORD") or ""
    with psycopg.connect(_ops_dsn(), autocommit=True) as conn:
        n = sync(conn, desired_roles(pw))
        rows = conn.execute("SELECT user_sub, role FROM security.user_roles ORDER BY 1").fetchall()
    print(f"synced {n} user-role memberships from Keycloak: {rows}")


if __name__ == "__main__":
    main()

"""One entitlement table, enforced in every path (blueprint §12.2; P11 deep dive §3).

A caller's grants are (fund_id, book_id) pairs; book_id NULL means every book of the fund. The
service layer checks explicit arguments BEFORE a query (a clear "not entitled" error) and checks
every returned row AFTER it (fail closed). Phase 11 session 1 adds Keycloak for identity and Trino
row filters as a second enforcement point; the table stays the single source of truth.
"""

from dataclasses import dataclass
from typing import Any

DDL = """
CREATE SCHEMA IF NOT EXISTS security;
CREATE TABLE IF NOT EXISTS security.role_grants (
    role       text NOT NULL,
    fund_id    text NOT NULL,
    book_id    text,                        -- NULL = every book of the fund
    granted_by text NOT NULL,
    valid_from date NOT NULL DEFAULT current_date,
    valid_to   date
);
CREATE TABLE IF NOT EXISTS security.user_roles (
    user_sub  text NOT NULL,
    role      text NOT NULL,
    synced_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (user_sub, role)
);
CREATE OR REPLACE VIEW security.user_entitlements AS
SELECT u.user_sub, g.fund_id, g.book_id
FROM security.user_roles u JOIN security.role_grants g ON g.role = u.role
WHERE g.valid_from <= current_date AND (g.valid_to IS NULL OR g.valid_to > current_date);
"""
# Local demo identities (P11 demo script): Meera sees every book, Sara only US long/short,
# Daniel only the credit book. Keycloak group sync replaces user_roles in session 1.
SEED = [
    ("risk_analyst", "TSR-MASTER", None),
    ("usls_pm", "TSR-MASTER", "TSR-USLS"),
    ("credit_ops", "TSR-MASTER", "TSR-PCRD"),
]
SEED_USERS = [("meera", "risk_analyst"), ("sara", "usls_pm"), ("daniel", "credit_ops")]


class NotEntitledError(PermissionError):
    pass


@dataclass(frozen=True)
class Caller:
    sub: str
    grants: frozenset[tuple[str, str | None]]

    def allows(self, fund_id: str, book_id: str | None = None) -> bool:
        """A book needs a grant on it or on the whole fund; a fund-level read needs a fund grant."""
        return any(
            f == fund_id and (b is None or (book_id is not None and b == book_id))
            for f, b in self.grants
        )

    def require(self, fund_id: str, book_id: str | None = None) -> None:
        if not self.allows(fund_id, book_id):
            what = book_id or f"fund-level data of {fund_id}"
            raise NotEntitledError(f"{self.sub} is not entitled to {what}")


def seed(conn: Any) -> None:
    conn.execute(DDL)
    if conn.execute("SELECT count(*) FROM security.role_grants").fetchone()[0] == 0:
        for role, fund, book in SEED:
            conn.execute(
                "INSERT INTO security.role_grants (role, fund_id, book_id, granted_by)"
                " VALUES (%s, %s, %s, 'seed')",
                (role, fund, book),
            )
    for sub, role in SEED_USERS:
        conn.execute(
            "INSERT INTO security.user_roles (user_sub, role) VALUES (%s, %s)"
            " ON CONFLICT DO NOTHING",
            (sub, role),
        )


def load(conn: Any, sub: str) -> Caller:
    rows = conn.execute(
        "SELECT fund_id, book_id FROM security.user_entitlements WHERE user_sub = %s", (sub,)
    )
    return Caller(sub, frozenset((r[0], r[1]) for r in rows.fetchall()))

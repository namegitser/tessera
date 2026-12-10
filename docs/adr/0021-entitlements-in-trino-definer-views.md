# 0021. Entitlements enforced in Trino by definer views over one grants table; Keycloak for identity

Status: Accepted · Date: 2026-12-07 (P11 session 1) · Blueprint §11.2, §12.1–12.2

## Context
Every governed read must apply the same entitlements: MCP tools, `query_data` SQL, the copilot
(session 3) and dashboards (Phase 12). Sara (US long/short) must never see the credit book,
whatever SQL a model writes. The grants live in one table, `security.role_grants` in the ops
Postgres, and users' roles come from the identity provider.

## Decision
- **Trino** reads Iceberg (REST catalog) and the ops Postgres (`security.user_entitlements`).
- **`iceberg.agent_views.*`** are `SECURITY DEFINER` Iceberg views, owned by admin.
  - Each one keeps only the rows for which an entitlement row exists for `current_user`, using the same rules as `tessera_core.queries.row_allowed`. Unknown books are never visible.
- **File-based access control:** users get SELECT on `agent_views` only. There is no access to base tables or to the `postgresql` catalog, and no writes.
  - The view owner needs `GRANT_SELECT` on the base tables.
- **`TrinoBackend`** connects as the calling user and reads only views.
  - The service layer still pre-checks arguments (clear `not entitled` errors) and post-checks rows: two enforcement points.
- **Keycloak** (realm `tessera`) issues the tokens.
  - The MCP server validates the RS256 signature (JWKS), `iss`, `exp` and `aud` = `tessera-mcp`, and checks a scope per tool.
  - The user key everywhere is `preferred_username`.
  - Role memberships are copied into `security.user_roles` by `make sync-roles`.

## Alternatives considered
- **Trino row filters** in `rules.json` on the base tables:
  - pro: no views to keep in step;
  - con: the filter lives in a JSON file next to the grants rather than as SQL in the catalog, and users would then name base tables directly, which loses the "allow-listed views" contract the semantic catalog describes.
- **Filtering only in the service layer** (what session 2 did with DuckDB): one enforcement point. A new path, such as Superset, would have to remember to filter.
- **Grants in Keycloak** (roles named per fund/book, carried in the token):
  - pro: no sync job;
  - con: tokens grow with every book, a revoked grant lives until the token expires, and Trino can't read a token. The grants table stays the single source of truth.

## Consequences
- **Local Trino is unauthenticated**, so any client can claim any user. That's acceptable on a laptop only. AWS uses Athena + Lake Formation (Phase 14), and on-behalf-of token exchange replaces the trusted username (Phase 13).
- **Views on tables that don't exist yet fail to create.** `make trino-views` skips them and is re-run after the first posting (the `credit.*` tables).
- **The realm file replaces Keycloak's built-in client scopes**, so `tessera-identity` re-adds `sub`, `preferred_username` and realm roles.
- **Single-file bind mounts break when an editor replaces the file** (Docker Desktop keeps the old inode). After editing `rules.json`, recreate the container, which also reloads the rules.

"""Create Superset's Trino connection, demo users, datasets, charts and dashboards (P12 step 5).

    make superset-init

Idempotent (find-or-create by name), so it doubles as "dashboards as code": a fresh `make up`
plus this script rebuilds the same dashboards. The Trino connection IMPERSONATES the logged-in
user, so Sara's dashboards go through the same entitlement-filtered views as her MCP tools.
Demo users get Superset's Alpha role (they may open every dashboard; Trino decides which ROWS).
"""

import json
import os
import sys
from typing import Any

import httpx
from dotenv import dotenv_values

URL = os.environ.get("TESSERA_SUPERSET_URL", "http://localhost:8088")
ENV = dotenv_values(".env")
DEMO_USERS = [("meera", "Meera", "Analyst"), ("sara", "Sara", "PM"), ("daniel", "Daniel", "Ops")]
DATASETS = [
    ("ops_mart", "v_nav_control"),
    ("ops_mart", "v_break_ageing"),
    ("risk_mart", "v_exposure_daily"),
    ("risk_mart", "v_loan_daily"),
    ("ops_mart", "v_pipeline_runs"),
    ("ops_mart", "v_ai_ops_daily"),
    ("ops_mart", "v_eval_scores"),
    ("ops_mart", "v_review_outcomes"),
]


def sql(expr: str, label: str) -> dict[str, Any]:
    return {"expressionType": "SQL", "sqlExpression": expr, "label": label}


# dashboard -> charts: (name, dataset, viz, params)
DASHBOARDS: dict[str, list[tuple[str, str, str, dict[str, Any]]]] = {
    "NAV control": [
        (
            "NAV (latest, USD)",
            "v_nav_control",
            "big_number_total",
            {"metric": sql("max_by(nav, business_date)", "NAV")},
        ),
        (
            "NAV per share and status by class",
            "v_nav_control",
            "table",
            {
                "query_mode": "raw",
                "all_columns": [
                    "business_date",
                    "share_class_id",
                    "nav_per_share",
                    "prev_nav_per_share",
                    "daily_return",
                    "nav_status",
                    "nav_version",
                    "residual_base",
                ],
                "order_by_cols": [json.dumps(["business_date", False])],
            },
        ),
    ],
    "Reconciliation": [
        (
            "Open breaks",
            "v_break_ageing",
            "big_number_total",
            {
                "metric": sql("count(*)", "breaks"),
                "adhoc_filters": [
                    {"expressionType": "SQL", "clause": "WHERE", "sqlExpression": "status = 'OPEN'"}
                ],
            },
        ),
        (
            "Break value (USD, absolute)",
            "v_break_ageing",
            "big_number_total",
            {"metric": sql("sum(abs_diff_base)", "USD")},
        ),
        (
            "Breaks by age bucket and counterparty",
            "v_break_ageing",
            "table",
            {
                "query_mode": "aggregate",
                "groupby": ["age_bucket", "counterparty_id", "book_id"],
                "metrics": [sql("count(*)", "breaks"), sql("sum(abs_diff_base)", "abs diff USD")],
            },
        ),
        (
            "Predicted causes",
            "v_break_ageing",
            "table",
            {
                "query_mode": "aggregate",
                "groupby": ["predicted_cause", "rule_cause_hint"],
                "metrics": [sql("count(*)", "breaks")],
            },
        ),
    ],
    "Exposure and risk": [
        (
            "Gross exposure (USD)",
            "v_exposure_daily",
            "big_number_total",
            {"metric": sql("sum(gross_mv_base)", "gross")},
        ),
        (
            "Net exposure (USD)",
            "v_exposure_daily",
            "big_number_total",
            {"metric": sql("sum(market_value_base)", "net")},
        ),
        (
            "Exposure by book and asset class",
            "v_exposure_daily",
            "table",
            {
                "query_mode": "aggregate",
                "groupby": ["business_date", "book_id", "asset_class"],
                "metrics": [
                    sql("sum(gross_mv_base)", "gross USD"),
                    sql("sum(market_value_base)", "net USD"),
                ],
            },
        ),
        (
            "Loans: balances and current rate",
            "v_loan_daily",
            "table",
            {
                "query_mode": "raw",
                "all_columns": [
                    "business_date",
                    "loan_id",
                    "principal_outstanding",
                    "undrawn_commitment",
                    "all_in_rate",
                    "spread_duration",
                ],
            },
        ),
    ],
    "Private credit": [
        (
            "Principal outstanding (USD, latest day)",
            "v_loan_daily",
            "big_number_total",
            {"metric": sql("sum(principal_outstanding)", "principal")},
        ),
        (
            "Undrawn commitments (USD)",
            "v_loan_daily",
            "big_number_total",
            {"metric": sql("sum(undrawn_commitment)", "undrawn")},
        ),
        (
            "Interest for the current period (USD)",
            "v_loan_daily",
            "big_number_total",
            {"metric": sql("sum(computed_interest)", "interest")},
        ),
        (
            "Rate resets: reference rate, spread, floor, all-in",
            "v_loan_daily",
            "table",
            {
                "query_mode": "raw",
                "all_columns": [
                    "loan_id",
                    "period_start",
                    "period_end",
                    "ref_rate",
                    "spread",
                    "floor",
                    "all_in_rate",
                    "computed_interest",
                ],
            },
        ),
    ],
    "Data operations": [
        (
            "Job success rate",
            "v_pipeline_runs",
            "big_number_total",
            {"metric": sql("avg(CASE WHEN status = 'SUCCESS' THEN 1.0 ELSE 0.0 END)", "success")},
        ),
        (
            "Failed runs",
            "v_pipeline_runs",
            "table",
            {
                "query_mode": "raw",
                "all_columns": ["business_date", "job_name", "try_number", "started_at", "error"],
                "adhoc_filters": [
                    {
                        "expressionType": "SQL",
                        "clause": "WHERE",
                        "sqlExpression": "status = 'FAILED'",
                    }
                ],
            },
        ),
        (
            "Runs and duration by job",
            "v_pipeline_runs",
            "table",
            {
                "query_mode": "aggregate",
                "groupby": ["job_name", "status"],
                "metrics": [sql("count(*)", "runs"), sql("max(duration_s)", "max seconds")],
            },
        ),
    ],
    "AI operations": [
        (
            "Agent runs by day",
            "v_ai_ops_daily",
            "table",
            {
                "query_mode": "raw",
                "all_columns": [
                    "run_date",
                    "agent",
                    "runs",
                    "errors",
                    "paused_for_human",
                    "llm_calls",
                    "tokens_in",
                    "tokens_out",
                    "p95_latency_ms",
                ],
            },
        ),
        (
            "Eval scores (release evals and the daily canary)",
            "v_eval_scores",
            "table",
            {
                "query_mode": "raw",
                "all_columns": ["run_at", "suite", "score", "threshold", "passed"],
                "order_by_cols": [json.dumps(["run_at", False])],
            },
        ),
        (
            "Human review outcomes (override rate)",
            "v_review_outcomes",
            "table",
            {
                "query_mode": "aggregate",
                "groupby": ["doc_type", "status"],
                "metrics": [sql("sum(items)", "items")],
            },
        ),
    ],
}


class Superset:
    def __init__(self) -> None:
        self.c = httpx.Client(base_url=URL, timeout=60)
        token = self.c.post(
            "/api/v1/security/login",
            json={
                "username": "admin",
                "password": ENV["TESSERA_SUPERSET_ADMIN_PASSWORD"],
                "provider": "db",
            },
        ).json()
        self.c.headers["Authorization"] = f"Bearer {token['access_token']}"
        self.c.headers["X-CSRFToken"] = self.c.get("/api/v1/security/csrf_token/").json()["result"]
        self.c.headers["Referer"] = URL

    def find(self, resource: str, col: str, value: str) -> int | None:
        q = json.dumps({"filters": [{"col": col, "opr": "eq", "value": value}]})
        hits = self.c.get(f"/api/v1/{resource}/", params={"q": q}).json().get("result", [])
        return hits[0]["id"] if hits else None

    def ensure(self, resource: str, col: str, value: str, body: dict[str, Any]) -> int:
        found = self.find(resource, col, value)
        if found:
            return found
        r = self.c.post(f"/api/v1/{resource}/", json=body)
        if r.status_code >= 300:
            raise SystemExit(f"create {resource} {value}: {r.status_code} {r.text[:300]}")
        return int(r.json()["id"])


def main() -> None:  # pragma: no cover (live Superset)
    s = Superset()
    db = s.ensure(
        "database",
        "database_name",
        "Tessera (Trino)",
        {
            "database_name": "Tessera (Trino)",
            "sqlalchemy_uri": "trino://admin@trino:8080/iceberg",
            "impersonate_user": True,
            "expose_in_sqllab": True,
            "allow_run_async": False,
            "extra": json.dumps({"allows_virtual_table_explore": True}),
        },
    )
    alpha = [
        r["id"]
        for r in s.c.get(
            "/api/v1/security/roles/", params={"q": json.dumps({"page_size": 100})}
        ).json()["result"]
        if r["name"] == "Alpha"
    ]
    for username, first, last in DEMO_USERS:
        if not s.find("security/users", "username", username):
            r = s.c.post(
                "/api/v1/security/users/",
                json={
                    "username": username,
                    "first_name": first,
                    "last_name": last,
                    "email": f"{username}@tessera.example",
                    "password": ENV["TESSERA_SUPERSET_ADMIN_PASSWORD"],
                    "active": True,
                    "roles": alpha,
                },
            )
            print(f"user {username}: {r.status_code}")
    datasets = {
        name: s.ensure(
            "dataset", "table_name", name, {"database": db, "schema": schema, "table_name": name}
        )
        for schema, name in DATASETS
    }
    for title, charts in DASHBOARDS.items():
        dash = s.ensure(
            "dashboard", "dashboard_title", title, {"dashboard_title": title, "published": True}
        )
        ids = []
        for name, ds, viz, params in charts:
            body = {
                "slice_name": name,
                "viz_type": viz,
                "datasource_id": datasets[ds],
                "datasource_type": "table",
                "params": json.dumps(
                    {
                        "viz_type": viz,
                        "datasource": f"{datasets[ds]}__table",
                        "row_limit": 1000,
                        "adhoc_filters": [],
                        **params,
                    }
                ),
                "dashboards": [dash],
            }
            ids.append(s.ensure("chart", "slice_name", name, body))
        layout: dict[str, Any] = {
            "DASHBOARD_VERSION_KEY": "v2",
            "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
            "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
        }
        for i in range(0, len(ids), 2):
            row = f"ROW-{i}"
            layout["GRID_ID"]["children"].append(row)
            layout[row] = {
                "type": "ROW",
                "id": row,
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID"],
                "meta": {"background": "BACKGROUND_TRANSPARENT"},
            }
            for cid in ids[i : i + 2]:
                key = f"CHART-{cid}"
                layout[row]["children"].append(key)
                layout[key] = {
                    "type": "CHART",
                    "id": key,
                    "children": [],
                    "parents": ["ROOT_ID", "GRID_ID", row],
                    "meta": {"chartId": cid, "width": 6, "height": 50},
                }
        r = s.c.put(f"/api/v1/dashboard/{dash}", json={"position_json": json.dumps(layout)})
        print(
            f"dashboard {title}: {len(ids)} charts ({r.status_code})"
            f" {URL}/superset/dashboard/{dash}/"
        )


if __name__ == "__main__":
    sys.exit(main())

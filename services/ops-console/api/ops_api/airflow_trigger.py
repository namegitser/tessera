"""Start nav_signoff_apply after a sign-off commits (P10 deep dive §11, "NAV sign-off propagation").

ops.nav_signoffs is the workflow's source of truth; the DAG mirrors SIGNED_OFF into the books
(accounting.nav, ops_mart.fact_nav_daily). The run id is derived from the sign-off, so a repeated
trigger (a retry, a double click) gets 409 from Airflow instead of a second run.
"""

import logging
import os
from datetime import date

log = logging.getLogger(__name__)


def run_id(business_date: date, book_id: str, nav_version: int) -> str:
    return f"signoff__{business_date}__{book_id}__v{nav_version}"


def trigger_signoff_apply(
    business_date: date, book_id: str, nav_version: int, maker: str, checker: str
) -> str:
    """TRIGGERED, ALREADY_TRIGGERED, NOT_CONFIGURED (no Airflow, e.g. tests) or FAILED.

    Never raises: the sign-off is committed already, and a failed trigger is re-run by hand
    (`airflow dags trigger nav_signoff_apply --conf ...`); the console shows the outcome.
    """
    api = os.environ.get("TESSERA_AIRFLOW_API")
    if not api:
        return "NOT_CONFIGURED"
    import httpx

    try:
        token = httpx.post(
            f"{api}/auth/token",
            json={
                "username": os.environ.get("TESSERA_AIRFLOW_USER", "admin"),
                "password": os.environ.get("TESSERA_AIRFLOW_PASSWORD", ""),
            },
            timeout=10,
        ).json()["access_token"]
        response = httpx.post(
            f"{api}/api/v2/dags/nav_signoff_apply/dagRuns",
            headers={"Authorization": f"Bearer {token}"},
            json={
                "dag_run_id": run_id(business_date, book_id, nav_version),
                "logical_date": None,
                "conf": {
                    "business_date": business_date.isoformat(),
                    "book_id": book_id,
                    "nav_version": nav_version,
                    "maker": maker,
                    "checker": checker,
                },
            },
            timeout=10,
        )
    except (httpx.HTTPError, KeyError, ValueError):
        log.warning("nav_signoff_apply trigger failed", exc_info=True)
        return "FAILED"
    if response.status_code == 409:
        return "ALREADY_TRIGGERED"
    if response.is_success:
        return "TRIGGERED"
    log.warning("nav_signoff_apply trigger: HTTP %s %s", response.status_code, response.text[:200])
    return "FAILED"

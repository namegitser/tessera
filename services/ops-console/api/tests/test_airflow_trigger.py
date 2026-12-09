"""P10 step 20: the sign-off -> nav_signoff_apply trigger is idempotent and never raises."""

from datetime import date
from typing import Any

import httpx
import pytest

from ops_api import airflow_trigger
from ops_api.airflow_trigger import run_id, trigger_signoff_apply

D = date(2026, 3, 16)


class Reply:
    def __init__(self, status: int, body: dict[str, Any] | None = None) -> None:
        self.status_code, self._body, self.text = status, body or {}, ""
        self.is_success = 200 <= status < 300

    def json(self) -> dict[str, Any]:
        return self._body


def fake_airflow(monkeypatch: pytest.MonkeyPatch, run_status: int) -> list[dict[str, Any]]:
    sent: list[dict[str, Any]] = []

    def post(url: str, **kw: Any) -> Reply:
        if url.endswith("/auth/token"):
            return Reply(200, {"access_token": "t"})
        sent.append(kw["json"])
        return Reply(run_status)

    monkeypatch.setenv("TESSERA_AIRFLOW_API", "http://airflow:8080")
    monkeypatch.setattr(httpx, "post", post)
    return sent


def test_not_configured_without_airflow(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("TESSERA_AIRFLOW_API", raising=False)
    assert trigger_signoff_apply(D, "TSR-MASTER", 1, "arjun", "finance_lead") == "NOT_CONFIGURED"


def test_run_id_is_derived_from_the_signoff(monkeypatch: pytest.MonkeyPatch) -> None:
    sent = fake_airflow(monkeypatch, 200)
    assert trigger_signoff_apply(D, "TSR-MASTER", 1, "arjun", "finance_lead") == "TRIGGERED"
    assert (
        sent[0]["dag_run_id"] == run_id(D, "TSR-MASTER", 1) == "signoff__2026-03-16__TSR-MASTER__v1"
    )
    assert sent[0]["conf"] == {
        "business_date": "2026-03-16",
        "book_id": "TSR-MASTER",
        "nav_version": 1,
        "maker": "arjun",
        "checker": "finance_lead",
    }


def test_second_trigger_is_refused_not_rerun(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_airflow(monkeypatch, 409)  # Airflow: that dag_run_id exists
    assert trigger_signoff_apply(D, "TSR-MASTER", 1, "arjun", "finance_lead") == "ALREADY_TRIGGERED"


def test_airflow_down_is_reported_not_raised(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TESSERA_AIRFLOW_API", "http://airflow:8080")

    def down(url: str, **kw: Any) -> Reply:
        raise httpx.ConnectError("refused")

    monkeypatch.setattr(httpx, "post", down)
    assert airflow_trigger.trigger_signoff_apply(D, "TSR-MASTER", 1, "a", "b") == "FAILED"

"""Minimal console UI (P10 leftover): login gate, and maker-checker enforced through the pages
(the pages call the same endpoint functions, so the same rules hold)."""

import os
from collections.abc import Iterator

import psycopg
import pytest
from fastapi.testclient import TestClient

from ops_api.db import migrate
from ops_api.main import app


def test_pages_require_login() -> None:
    client = TestClient(app, follow_redirects=False)
    r = client.get("/ui/review")
    assert r.status_code == 303 and r.headers["location"] == "/ui/login"
    assert client.get("/ui/login").status_code == 200


@pytest.fixture(scope="module")
def db() -> Iterator[str]:
    url = os.environ.get("TESSERA_OPS_DSN")
    if not url:
        pytest.skip("needs the ops database: TESSERA_OPS_DSN")
    migrate(url)
    yield url


def signed_in(sub: str) -> TestClient:
    c = TestClient(app, follow_redirects=False)
    assert c.post("/ui/login", data={"sub": sub}).status_code == 303
    return c


def test_maker_cannot_sign_off_own_review_via_ui(db: str) -> None:
    with psycopg.connect(db, autocommit=True) as conn:
        conn.execute(
            "DELETE FROM ops.nav_signoffs WHERE business_date = '2031-01-02'"
        )  # test-only date
    form = {"business_date": "2031-01-02", "book_id": "TSR-MASTER", "nav_version": "1"}
    maker, checker = signed_in("arjun"), signed_in("finance_lead")
    assert (
        maker.post(
            "/ui/nav", data=form | {"step": "review", "recommendation": "SIGN_OFF"}
        ).status_code
        == 303
    )
    own = maker.post("/ui/nav", data=form | {"step": "signoff"})
    assert "maker-checker" in own.headers["location"]
    ok = checker.post("/ui/nav", data=form | {"step": "signoff"})
    assert "error" not in ok.headers["location"]
    with psycopg.connect(db) as conn:
        row = conn.execute(
            "SELECT status, maker_id, checker_id FROM ops.nav_signoffs"
            " WHERE business_date = '2031-01-02'"
        ).fetchone()
    assert row == ("SIGNED_OFF", "arjun", "finance_lead")

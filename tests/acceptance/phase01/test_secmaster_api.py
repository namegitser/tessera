"""Phase 01 acceptance spec: security master identifier lookup and resolution (blueprint §6.1).

Black-box over HTTP against a running service (TESSERA_SECMASTER_URL, default
http://localhost:8090). Until Phase 01 builds it, every call fails, which strict xfail expects.
"""

import json
import os
import urllib.error
import urllib.request

import pytest

pytestmark = pytest.mark.xfail(strict=True, reason="spec for Phase 01: security master API")

BASE = os.environ.get("TESSERA_SECMASTER_URL", "http://localhost:8090")


def _call(method: str, path: str, body: dict[str, str] | None = None) -> tuple[int, dict[str, str]]:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(  # noqa: S310  (fixed local base URL)
        BASE + path, data=data, method=method, headers={"Content-Type": "application/json"}
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:  # noqa: S310
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def test_lookup_rejects_bad_check_digit() -> None:
    # Apple's ISIN is US0378331005; changing the check digit must be refused, not looked up.
    status, _ = _call("GET", "/securities?isin=US0378331006")
    assert status == 400


def test_lookup_valid_isin_is_found_or_unknown_never_an_error() -> None:
    status, _ = _call("GET", "/securities?isin=US0378331005")
    assert status in (200, 404)


def test_resolve_is_idempotent() -> None:
    first_status, first = _call("POST", "/securities/resolve", {"isin": "US0378331005"})
    second_status, second = _call("POST", "/securities/resolve", {"isin": "US0378331005"})
    assert first_status in (200, 201) and second_status == 200
    assert first["security_id"] == second["security_id"]

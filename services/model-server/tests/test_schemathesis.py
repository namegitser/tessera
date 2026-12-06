"""Property-based contract test (P09 step 6; deep dive §4): requests generated from the OpenAPI
document, valid and invalid. No 5xx, every response conforms to its schema and content type, and
every status code is documented."""

import pytest
import schemathesis

from app.main import app

schema = schemathesis.openapi.from_asgi("/openapi.json", app)


@pytest.fixture(autouse=True)
def _models(loaded: None) -> None:
    """Models loaded once for the session (conftest)."""


@schema.parametrize()
def test_api_contract(case: schemathesis.Case) -> None:
    case.call_and_validate()

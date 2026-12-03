"""Network access for the seed builder: SEC EDGAR, OpenFIGI, the security master (P01 step 13)."""

import json
import os
import time
from collections.abc import Sequence
from datetime import date
from decimal import Decimal
from typing import Any

import httpx

from seed_builder.listing import composite_ticker


def sec_get(url: str) -> bytes:
    """GET from SEC EDGAR. SEC fair access requires a contact in the User-Agent; the owner sets it
    in .env as TESSERA_SEC_USER_AGENT, and this code only reads it."""
    user_agent = os.environ.get("TESSERA_SEC_USER_AGENT")
    if not user_agent:
        raise SystemExit("Set TESSERA_SEC_USER_AGENT in .env (see .env.example) first.")
    response = httpx.get(url, headers={"User-Agent": user_agent}, timeout=60)
    response.raise_for_status()
    time.sleep(0.2)  # SEC allows at most 10 requests per second
    return response.content


def openfigi_composite_tickers(isins: Sequence[str]) -> dict[str, str | None]:
    """ISIN -> ticker of OpenFIGI's US composite listing. 10 ISINs per request; without an API
    key OpenFIGI allows 25 requests a minute, so requests are spaced 2.5 s apart."""
    key = os.environ.get("TESSERA_OPENFIGI_API_KEY")
    headers = {"Content-Type": "application/json"} | ({"X-OPENFIGI-APIKEY": key} if key else {})
    tickers: dict[str, str | None] = {}
    for start in range(0, len(isins), 10):
        batch = list(isins[start : start + 10])
        jobs = [{"idType": "ID_ISIN", "idValue": isin} for isin in batch]
        response = httpx.post(
            "https://api.openfigi.com/v3/mapping", json=jobs, headers=headers, timeout=60
        )
        response.raise_for_status()
        for isin, answer in zip(batch, response.json(), strict=True):  # answers keep job order
            tickers[isin] = composite_ticker(answer.get("data", []))
        time.sleep(0.3 if key else 2.5)
    return tickers


class SecurityMaster:
    """A thin client for the security master's REST API. JSON numbers are read as Decimal:
    Python's default would turn 0.0100000000 into a float."""

    def __init__(self, base_url: str) -> None:
        self._http = httpx.Client(base_url=base_url, timeout=120)

    def resolve(self, isin: str, as_of: date) -> tuple[int, dict[str, Any]]:
        response = self._http.post(
            "/securities/resolve", json={"isin": isin, "as_of": as_of.isoformat()}
        )
        return response.status_code, _json(response)

    def activate(
        self, security_id: str, currency: str, mic: str, ticker: str, valid_from: date
    ) -> tuple[int, dict[str, Any]]:
        body = {
            "currency": currency,
            "primary_mic": mic,
            "ticker": ticker,
            "valid_from": valid_from.isoformat(),
        }
        response = self._http.post(f"/securities/{security_id}/activate", json=body)
        return response.status_code, _json(response)

    def get(self, security_id: str) -> dict[str, Any]:
        """The security as of today (its open version and current identifiers)."""
        response = self._http.get(f"/securities/{security_id}")
        response.raise_for_status()
        return _json(response)


def _json(response: httpx.Response) -> dict[str, Any]:
    parsed: dict[str, Any] = json.loads(response.text or "{}", parse_float=Decimal)
    return parsed

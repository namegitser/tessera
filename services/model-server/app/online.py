"""Online features from Feast's feature server (P09 step 11; deep dive §6; ADR 0019).

Feast runs in its own environment (pandas < 3), so the server talks to `feast serve` over HTTP,
Feast's documented protocol, instead of decoding Feast's internal Redis layout. One request per
batch carries every entity (the HTTP equivalent of Redis pipelining). The call has a budget: past
it, or on any error, the features stay missing and the response says degraded=true.
"""

from typing import Any

import httpx

from app.resilience import LastKnown
from app.settings import Settings

VIEWS = {  # entity kind -> (feature view, join key, features the payload may lack)
    "price": (
        "price_stats",
        "security_id",
        [
            "ret_1d",
            "ret_z_own",
            "ret_vs_sector",
            "ret_vs_beta_index",
            "vendor_disagreement_bp",
            "days_unchanged",
            "pct_outside_52w",
            "prev_close",  # tick context (P09 §6): with the tick price -> ret_1d, ret_z_own
            "ewma_vol_daily",
        ],
    ),
    "break": (
        "break_stats",
        "break_id",
        [
            "security_type",
            "days_since_trade",
            "ca_within_3d",
            "unsettled_qty_match",
            "sec_break_rate_60d",
            "existed_yesterday",
        ],
    ),
}
_client: httpx.AsyncClient | None = None
LAST_KNOWN = LastKnown()  # per worker: the degrade path when the store is down


def client() -> httpx.AsyncClient:
    global _client  # one pooled client per worker: a TCP connect costs more than the read
    if _client is None:
        _client = httpx.AsyncClient()
    return _client


async def fetch(kind: str, ids: list[str], settings: Settings) -> dict[str, dict[str, Any]]:
    """{entity id: {feature: value}} for the ids Feast knows; {} on timeout or error."""
    if not settings.feature_server_url or kind not in VIEWS or not ids:
        return {}
    view, key, names = VIEWS[kind]
    body = {"features": [f"{view}:{n}" for n in names], "entities": {key: ids}}
    try:
        r = await client().post(
            f"{settings.feature_server_url}/get-online-features",
            json=body,
            timeout=settings.feature_budget_ms / 1000,
        )
        r.raise_for_status()
        data = r.json()
    except (httpx.HTTPError, ValueError):
        return {}
    columns = data["metadata"]["feature_names"]
    out: dict[str, dict[str, Any]] = {i: {} for i in ids}
    for col, result in zip(columns, data["results"], strict=True):
        if col == key:
            continue
        for i, value, status in zip(ids, result["values"], result["statuses"], strict=True):
            if status == "PRESENT" and value is not None:
                out[i][col] = value
    return out

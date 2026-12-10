"""Request -> model input (P09 deep dive §6; session 2 adds the Feast online store).

On-demand features are computed from the request with the SAME functions training used
(tessera_features), then encoded by the SAME encoder. A context feature the request does not carry
becomes NaN and is reported, so the response can say degraded=true instead of guessing.
"""

from decimal import Decimal
from typing import Any

import numpy as np

from app.schemas import BreakPayload, PricePayload
from tessera_features.encode import encode
from tessera_features.price_features import tick_return_z

CONTEXT = [
    "days_since_trade",
    "ca_within_3d",
    "unsettled_qty_match",
    "sec_break_rate_60d",
    "existed_yesterday",
    "security_type",
]


def _dec(v: str | None) -> Decimal | None:
    return None if v is None else Decimal(v)


def _ratio(a: Decimal | None, b: Decimal | None) -> float | None:
    return None if a is None or b is None or b == 0 else float(a / b)


def break_row(p: BreakPayload) -> tuple[dict[str, Any], list[str]]:
    amount = Decimal(p.amount_base)
    price_ratio = _ratio(_dec(p.our_price), _dec(p.their_price))
    row: dict[str, Any] = {
        "log_abs_amount": float(np.log1p(float(abs(amount)))),
        "amount_sign": (amount > 0) - (amount < 0),
        "qty_ratio": _ratio(_dec(p.our_qty), _dec(p.their_qty)),
        "frac_mv_from_qty": _ratio(_dec(p.qty_effect), amount),
        "price_diff_bp": None if price_ratio is None else (price_ratio - 1) * 10_000,
        "break_kind": p.break_kind,
        "counterparty_id": p.counterparty_id,
    }
    missing = [c for c in CONTEXT if getattr(p, c) is None]
    row |= {c: getattr(p, c) for c in CONTEXT}
    return row, missing


PRICE_FEATURES = [
    "ret_1d",
    "ret_z_own",
    "ret_vs_sector",
    "ret_vs_beta_index",
    "vendor_disagreement_bp",
    "days_unchanged",
    "pct_outside_52w",
    "ca_flag",
]


def price_row(p: PricePayload) -> tuple[dict[str, Any], list[str]]:
    """A tick is scored as "if the day closed here": its return against the last official close,
    z-scored by daily volatility, with the ONE shared tick_return_z (P09 §6)."""
    row = {k: getattr(p, k) for k in PRICE_FEATURES}
    if p.tick_price is not None and p.prev_close:
        if row["ret_1d"] is None:
            row["ret_1d"] = p.tick_price / p.prev_close - 1
        if row["ret_z_own"] is None and p.ewma_vol_daily:
            row["ret_z_own"] = tick_return_z(p.tick_price, p.prev_close, p.ewma_vol_daily)
    return row, [k for k, v in row.items() if v is None]


def vector(entity: BreakPayload | PricePayload, version: str) -> tuple[np.ndarray, list[str]]:
    row, missing = break_row(entity) if isinstance(entity, BreakPayload) else price_row(entity)
    return np.array(encode(row, version), dtype=np.float32), missing


async def enrich(
    entities: list[BreakPayload | PricePayload], settings: Any
) -> tuple[list[BreakPayload | PricePayload], set[int]]:
    """Fill context features the caller did not send from the online store (one call per kind).
    If the store does not answer, the last values seen for that entity are used and the entity's
    index is returned as stale, so the response still says degraded=true."""
    from app.online import LAST_KNOWN, VIEWS, fetch

    out, stale = list(entities), set()
    for kind, (_, key, names) in VIEWS.items():
        idx = [
            i
            for i, e in enumerate(out)
            if e.kind == kind and any(getattr(e, n) is None for n in names)
        ]
        if not idx:
            continue
        ids = [getattr(out[i], key) for i in idx]
        found = await fetch(kind, ids, settings)
        for i, eid in zip(idx, ids, strict=True):
            values = found.get(eid)
            if values:
                LAST_KNOWN.put(eid, values)
            elif settings.feature_server_url and (values := LAST_KNOWN.get(eid)):
                stale.add(i)
            fill = {
                n: _coerce(n, values[n])
                for n in names
                if getattr(out[i], n) is None and n in (values or {})
            }
            if fill:
                out[i] = out[i].model_copy(update=fill)
    return out, stale


BOOLEAN = {"ca_within_3d", "unsettled_qty_match", "existed_yesterday"}


def _coerce(name: str, value: Any) -> Any:
    """Feast stores booleans as 0/1 (the export's choice): back to bool for the payload."""
    return bool(value) if name in BOOLEAN else value

"""Deterministic normalisation of extracted values (P10 extraction; found by the real-model eval).

The model copies values EXACTLY as the document writes them ("USD 92,000.00", "16-Mar-2026",
"Term SOFR + 600 bps (11.30%)"), and quotes them as evidence. Turning those strings into the
schema's types is arithmetic-free parsing, so it is code, not the model: one place, tested,
idempotent (already-clean values pass through unchanged). Anything unparseable is left as is,
so schema validation fails and the notice goes to human review, never a silent guess.
"""

import re
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any, get_args

from tessera_core.credit.schemas import SCHEMAS

DATE_FORMATS = ["%Y-%m-%d", "%d-%b-%Y", "%B %d, %Y", "%d/%m/%Y", "%d %B %Y"]
NUMBER = re.compile(r"[-+]?\d[\d,]*(?:\.\d+)?")
PERCENT_IN_PARENS = re.compile(r"\(([-+]?\d[\d,]*(?:\.\d+)?)\s*%\)")


def _decimal(v: Any) -> Any:
    if isinstance(v, (Decimal, int)):
        return v
    s = str(v).strip()
    paren = PERCENT_IN_PARENS.search(s)  # "Term SOFR + 600 bps (11.30%)": the stated total
    found = [paren.group(1)] if paren else NUMBER.findall(s)
    if len(found) != 1:
        return v  # none or ambiguous: leave it for validation to reject
    try:
        return Decimal(found[0].replace(",", ""))
    except InvalidOperation:
        return v


def _date(v: Any) -> Any:
    if isinstance(v, date):
        return v.isoformat()
    s = str(v).strip()
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(s, fmt).date().isoformat()  # noqa: DTZ007 (a calendar date)
        except ValueError:
            continue
    return v


def _int(v: Any) -> Any:
    d = _decimal(v)
    return int(d) if isinstance(d, Decimal) and d == d.to_integral_value() else d


def normalise(doc_type: str, raw: dict[str, Any]) -> dict[str, Any]:
    schema = SCHEMAS.get(doc_type)
    if schema is None:
        return raw
    out = dict(raw)
    for name, field in schema.model_fields.items():
        if name not in out or out[name] is None:
            continue
        kinds = set(get_args(field.annotation)) | {field.annotation}
        if Decimal in kinds:
            v = _decimal(out[name])
            out[name] = str(v) if isinstance(v, Decimal) else v
        elif date in kinds:
            out[name] = _date(out[name])
        elif int in kinds:
            out[name] = _int(out[name])
    return out

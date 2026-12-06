"""Fixed-width files: column-spec layouts, exact slicing and implied decimals (P05 deep dive §3).

Fixed-width text has no delimiters: meaning comes only from character positions, so the layout is a
versioned contract (contracts/files/*.yaml). Positions are 1-based and inclusive. Numbers carry
implied decimals ("+00000000020000000" with 4 implied decimals = 2,000.0000): parsed from the
digits as a Decimal, never through a float, and never by dividing (the point is inserted).
"""

from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml


class LayoutError(ValueError):
    """A line or field that does not match its layout (a truncated or corrupted file, or drift)."""


@dataclass(frozen=True)
class FieldSpec:
    name: str
    start: int  # 1-based
    length: int
    type: str = "str"  # str, decimal, int, date
    signed: bool = False
    implied_decimals: int = 0
    trim: str | None = None


@dataclass(frozen=True)
class RecordSpec:
    record_type: str
    length: int
    fields: list[FieldSpec]
    controls: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Layout:
    name: str
    version: int
    records: dict[str, RecordSpec]


def load_layout(path: Path) -> Layout:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    records = {
        rt: RecordSpec(
            rt, int(r["length"]), [FieldSpec(**f) for f in r["fields"]], r.get("controls", {})
        )
        for rt, r in raw["records"].items()
    }
    return Layout(raw["layout"], int(raw["version"]), records)


def slice_fields(line: str, spec: RecordSpec) -> dict[str, str]:
    """The raw text of every field of one record (trimmed where the spec says so)."""
    if len(line) != spec.length:
        raise LayoutError(f"record {line[:1]!r} length {len(line)} != {spec.length}")
    out = {}
    for f in spec.fields:
        text = line[f.start - 1 : f.start - 1 + f.length]
        out[f.name] = text.rstrip() if f.trim == "right" else text
    return out


def implied_decimal(raw: str, decimals: int, signed: bool) -> Decimal:
    """'+00000000020000000' (4 implied decimals) -> Decimal('2000.0000'), exactly."""
    sign, digits = (raw[0], raw[1:]) if signed else ("+", raw)
    if sign not in "+-" or not digits.isdigit():
        raise LayoutError(f"bad numeric field {raw!r}")
    value = Decimal(digits).scaleb(-decimals)
    return -value if sign == "-" else value


def format_implied(value: Decimal, length: int, decimals: int, signed: bool) -> str:
    """The inverse: Decimal('2000') -> '+00000000020000000' (length 18, 4 implied decimals)."""
    scaled = value.scaleb(decimals).to_integral_exact()
    if scaled != value.scaleb(decimals):
        raise LayoutError(f"{value} has more than {decimals} decimals")
    digits = str(abs(int(scaled))).rjust(length - (1 if signed else 0), "0")
    if signed:
        return ("-" if scaled < 0 else "+") + digits
    if scaled < 0:
        raise LayoutError(f"{value} is negative in an unsigned field")
    return digits

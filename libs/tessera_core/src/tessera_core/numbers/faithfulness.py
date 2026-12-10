"""Number faithfulness: every number in a model-written text must come from a tool (P10 §6;
blueprint §9.7, 100% threshold in §9.8).

A memo number is supported if some tool value, rounded to the decimals the memo displays, equals
it: "+42 bp" is supported by a daily return of 0.0042026, "16.1658" by NAV per share 16.1658.
Percent and basis points are read as fractions. Anything unsupported means the model invented or
computed a number, which in a sign-off memo is never acceptable.
"""

import re
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal

NUMBER = re.compile(r"(?<![\w.])([+\-−]?)(\d{1,3}(?:,\d{3})+|\d+)(\.\d+)?\s*(bp|bps|%)?")


@dataclass(frozen=True)
class MemoNumber:
    text: str
    value: Decimal  # as a fraction for % and bp
    decimals: int  # decimals of `value` that the text pins down


def extract_numbers(text: str) -> list[MemoNumber]:
    out = []
    for m in NUMBER.finditer(text):
        sign, whole, frac, unit = m.groups()
        digits = whole.replace(",", "") + (frac or "")
        value = Decimal(digits) * (-1 if sign in ("-", "−") else 1)
        shown = len(frac) - 1 if frac else 0
        if unit in ("bp", "bps"):
            value, shown = value / 10_000, shown + 4
        elif unit == "%":
            value, shown = value / 100, shown + 2
        out.append(MemoNumber(m.group(0).strip(), value, shown))
    return out


def supported_by(n: MemoNumber, values: list[Decimal]) -> bool:
    quantum = Decimal(1).scaleb(-n.decimals)
    return any(v.quantize(quantum, rounding=ROUND_HALF_UP) == n.value for v in values)


def unsupported(text: str, tool_values: dict[str, list[Decimal]]) -> list[MemoNumber]:
    everything = [v for values in tool_values.values() for v in values]
    return [n for n in extract_numbers(text) if not supported_by(n, everything)]


def evidence(text: str, tool_values: dict[str, list[Decimal]]) -> dict[str, str]:
    """Memo number -> the tool call id that supports it (shown as evidence links in the console)."""
    found = {}
    for n in extract_numbers(text):
        for call_id, values in tool_values.items():
            if supported_by(n, values):
                found[n.text] = call_id
                break
    return found

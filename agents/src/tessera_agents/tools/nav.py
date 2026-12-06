"""Read-only NAV tools for the review agent (P10 deep dive §6).

Each tool returns a plain result plus every number in it, keyed by a call id, so the memo's
faithfulness check can trace each number to a tool call. get_pnl_attribution returns SUBTOTALS
computed here (per security, per book, fees): a good memo needs them, and if they were missing, a
memo containing them would mean the model did the arithmetic.
"""

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Protocol


class NavData(Protocol):
    """Where tool data comes from: the NAV engine's outputs (Iceberg live, dicts in specs)."""

    def nav(self, book: str, day: str) -> dict[str, Any]: ...
    def attribution(self, book: str, day: str) -> list[dict[str, Any]]: ...
    def price_exceptions(self, day: str) -> list[dict[str, Any]]: ...
    def open_breaks(self, book: str) -> list[dict[str, Any]]: ...


@dataclass
class ToolLog:
    values: dict[str, list[Decimal]] = field(default_factory=dict)  # call id -> numbers returned
    results: dict[str, Any] = field(default_factory=dict)

    def record(self, name: str, result: Any) -> str:
        call_id = f"{name}#{sum(k.startswith(name) for k in self.values) + 1}"
        self.values[call_id] = list(_numbers(result))
        self.results[call_id] = result
        return call_id


def _numbers(obj: Any) -> list[Decimal]:
    if isinstance(obj, Decimal):
        return [obj]
    if isinstance(obj, dict):
        return [n for v in obj.values() for n in _numbers(v)]
    if isinstance(obj, list):
        return [n for v in obj for n in _numbers(v)]
    return []


def get_nav(data: NavData, log: ToolLog, book: str, day: str) -> dict[str, Any]:
    result = data.nav(book, day)
    log.record("get_nav", result)
    return result


def get_pnl_attribution(data: NavData, log: ToolLog, book: str, day: str) -> dict[str, Any]:
    rows = data.attribution(book, day)
    by_security: dict[str, Decimal] = {}
    fees = Decimal(0)
    for r in rows:
        if r["component"] == "FEE":
            fees += r["amount"]
        else:
            by_security[r["security"]] = by_security.get(r["security"], Decimal(0)) + r["amount"]
    result = {
        "components": rows,
        "subtotal_by_security": by_security,
        "fees_total": fees,
        "book_total": sum(by_security.values(), Decimal(0)) + fees,
    }
    log.record("get_pnl_attribution", result)
    return result


def get_price_exceptions(data: NavData, log: ToolLog, day: str) -> list[dict[str, Any]]:
    result = data.price_exceptions(day)
    log.record("get_price_exceptions", result)
    return result


def get_open_breaks(data: NavData, log: ToolLog, book: str) -> list[dict[str, Any]]:
    result = data.open_breaks(book)
    log.record("get_open_breaks", result)
    return result

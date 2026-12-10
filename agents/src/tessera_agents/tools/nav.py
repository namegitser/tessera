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
    def open_breaks(self, book: str, day: str) -> list[dict[str, Any]]: ...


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
    if isinstance(obj, int) and not isinstance(obj, bool):  # e.g. a NAV version: also sourced
        return [Decimal(obj)]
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


def get_open_breaks(data: NavData, log: ToolLog, book: str, day: str) -> list[dict[str, Any]]:
    result = data.open_breaks(book, day)
    log.record("get_open_breaks", result)
    return result


OPEN_BREAK = {"OPEN", "INVESTIGATING", "PROPOSED_FIX"}
RESIDUAL_FLOOR_USD = Decimal(100)  # same rule as the attribution engine's residual_flag (P03 §9):
RESIDUAL_FRACTION = Decimal("0.00001")  # |residual| > max(USD 100, 0.1 bp of NAV)
MATERIAL_BP = Decimal(1)  # design addition: a break of 1 bp of NAV or more goes in the notes
AFFECTS_NAV_BP = Decimal(50)  # 0.5% of NAV, the usual NAV-error materiality (Domain Doc): HOLD


class GoldNavData:
    """NavData over the lakehouse (any tessera_core Backend): the NAV engine's own outputs.

    The review is per fund, because NAV and its sign-off are per fund (accounting.nav). Breaks
    are the day's open ones in the fund's books; their size against NAV decides how they count.
    """

    def __init__(self, backend: Any, fund_books: set[str]) -> None:
        self.b, self.books = backend, fund_books

    def nav(self, book: str, day: str) -> dict[str, Any]:
        rows = [
            r for r in self.b.scan("accounting.nav", fund_id=book) if str(r["business_date"]) == day
        ]
        if not rows:
            raise LookupError(f"no NAV for {book} on {day}")
        version = max(r["nav_version"] for r in rows)
        rows = sorted(
            (r for r in rows if r["nav_version"] == version), key=lambda r: r["share_class_id"]
        )
        total = sum((r["nav"] for r in rows), Decimal(0))
        residual = rows[0].get("attribution_residual") or Decimal(0)  # a fund figure, on each class
        return {
            "fund_id": book,
            "nav_version": version,
            "nav_status": rows[0]["nav_status"],
            "nav_total": total,
            "classes": [
                {
                    "share_class_id": r["share_class_id"],
                    "nav": r["nav"],
                    "nav_per_share": r["nav_per_share"],
                    "daily_return": r["daily_return"],
                }
                for r in rows
            ],
            "tolerance_ok": not any(r["tolerance_flag"] for r in rows),
            "residual": residual,
            "residual_threshold": max(
                RESIDUAL_FLOOR_USD, (abs(total) * RESIDUAL_FRACTION).quantize(Decimal("0.01"))
            ),
        }

    def attribution(self, book: str, day: str) -> list[dict[str, Any]]:
        return [
            {
                "security": r.get("security_id") or r.get("book_id") or "fund",
                "component": "FEE" if r["component"] == "fees" else r["component"].upper(),
                "amount": r["amount_base"],
            }
            for r in self.b.scan("accounting.pnl_attribution")
            if str(r["business_date"]) == day and r["component"] != "RESIDUAL"  # residual: nav()
        ]

    def price_exceptions(self, day: str) -> list[dict[str, Any]]:
        flagged = [
            {
                "security_id": r["security_id"],
                "flag": r["quality_flag"],
                "rule_hits": r.get("rule_hits"),
            }
            for r in self.b.scan("market.price_quality")
            if str(r["price_date"]) == day and r.get("is_current") and r["quality_flag"] != "OK"
        ]
        overridden = [
            {
                "security_id": r["security_id"],
                "flag": "OVERRIDDEN",
                "price": r["price"],
                "reason": r["reason"],
            }
            for r in self.b.scan("market.price_overrides")
            if str(r["price_date"]) == day
        ]
        return flagged + overridden

    def open_breaks(self, book: str, day: str) -> list[dict[str, Any]]:
        out = []
        for r in self.b.scan("recon.breaks"):
            if str(r["business_date"]) != day or r["status"] not in OPEN_BREAK:
                continue
            if r.get("book_id") not in self.books | {None}:
                continue
            bp = r.get("materiality_bp")
            out.append(
                {
                    "break_id": r["break_id"],
                    "security_id": r.get("security_id"),
                    "counterparty_id": r["counterparty_id"],
                    "break_type": r["break_type"],
                    "diff_base": r["diff_base"],
                    "materiality_bp": bp,
                    "predicted_cause": r.get("predicted_cause"),
                    "material": bp is None or bp >= MATERIAL_BP,  # unknown size counts as material
                    "affects_nav": bp is not None and bp >= AFFECTS_NAV_BP,
                }
            )
        return out

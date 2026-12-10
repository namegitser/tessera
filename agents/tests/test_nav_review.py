"""NAV review agent (P10 step 17; Domain 22.8 Day 1): SIGN_OFF with a fully faithful memo; the
floor cannot be lowered by the model; a number with no source is caught and regenerated once."""

from decimal import Decimal
from typing import Any

from tessera_agents.graphs.nav_review import review

D = Decimal


class Day1:
    def __init__(self, residual: str = "0.00", affects_nav: bool = False) -> None:
        self.residual, self.affects_nav = D(residual), affects_nav

    def nav(self, book: str, day: str) -> dict[str, Any]:
        return {
            "nav": D("1616575.78"),
            "nav_per_share": D("16.1658"),
            "prior_nav_per_share": D("16.0981"),
            "daily_return": D("0.0042026"),
            "tolerance_ok": True,
            "residual": self.residual,
            "residual_threshold": D("0.01"),
        }

    def attribution(self, book: str, day: str) -> list[dict[str, Any]]:
        return [
            {"security": "Stock A", "component": "PRICE", "amount": D("5000.00")},
            {"security": "Stock A", "component": "TRADING", "amount": D("600.00")},
            {"security": "India book", "component": "PRICE", "amount": D("238.10")},
            {"security": "India book", "component": "FX", "amount": D("-142.29")},
            {"security": "fees", "component": "FEE", "amount": D("-20.00")},
            {"security": "fees", "component": "FEE", "amount": D("-0.33")},
            {"security": "fees", "component": "FEE", "amount": D("-66.16")},
        ]

    def price_exceptions(self, day: str) -> list[dict[str, Any]]:
        return []

    def open_breaks(self, book: str, day: str) -> list[dict[str, Any]]:
        return [
            {"break": "Stock A timing", "affects_nav": False, "material": False},
            {
                "break": "Stock B split not applied by broker",
                "affects_nav": self.affects_nav,
                "material": False,
            },
            {"break": "dividend timing", "affects_nav": False, "material": False},
        ]


class Writer:
    def __init__(self, recommendation: str, bodies: list[str]) -> None:
        self.recommendation, self.bodies, self.calls = recommendation, bodies, 0

    def write(self, tool_results: dict[str, Any], floor: str, avoid: list[str]) -> dict[str, str]:
        body = self.bodies[min(self.calls, len(self.bodies) - 1)]
        self.calls += 1
        return {"recommendation": self.recommendation, "body": body}


DAY1_MEMO = (
    "Recommend SIGN_OFF. NAV per share 16.1658 (+42 bp). Stock A +5,600 including trading; "
    "India book +95.81 (price +238.10, FX −142.29); fees −86.49; residual 0.00."
)


def test_memo_day1_signoff() -> None:
    memo = review(Day1(), Writer("SIGN_OFF", [DAY1_MEMO]), "TSR-USLS", "2026-03-16")
    assert memo.recommendation == "SIGN_OFF" and memo.floor == "SIGN_OFF"
    assert memo.faithfulness_ok and memo.unsupported_numbers == []
    assert memo.evidence["16.1658"].startswith("get_nav#") and memo.evidence["−86.49"].startswith(
        "get_pnl_attribution#"
    )


def test_floor_cannot_be_lowered() -> None:
    held = review(Day1(residual="12.50"), Writer("SIGN_OFF", [DAY1_MEMO]), "TSR-USLS", "2026-03-16")
    assert held.floor == "HOLD" and held.recommendation == "HOLD"  # the model said SIGN_OFF
    nav_break = review(
        Day1(affects_nav=True), Writer("SIGN_OFF", [DAY1_MEMO]), "TSR-USLS", "2026-03-16"
    )
    assert nav_break.recommendation == "HOLD"
    stricter = review(Day1(), Writer("HOLD", [DAY1_MEMO]), "TSR-USLS", "2026-03-16")
    assert stricter.recommendation == "HOLD"  # the model may be stricter than the floor


def test_unsupported_number_is_regenerated_then_flagged() -> None:
    invented = "Recommend SIGN_OFF. NAV per share 16.1658; Stock A +5,700."  # 5,700 exists nowhere
    w = Writer("SIGN_OFF", [invented, DAY1_MEMO])
    assert (
        review(Day1(), w, "TSR-USLS", "2026-03-16").faithfulness_ok and w.calls == 2
    )  # fixed on retry
    stubborn = review(Day1(), Writer("SIGN_OFF", [invented]), "TSR-USLS", "2026-03-16")
    assert not stubborn.faithfulness_ok and stubborn.unsupported_numbers == ["+5,700"]

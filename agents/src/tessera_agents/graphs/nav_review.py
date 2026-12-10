"""Agent 2: NAV review memo (P10 deep dive §6, step 18). The agent drafts; a human decides.

load tools -> deterministic floor -> memo (LLM) -> faithfulness check -> (regenerate once) -> save.
The recommendation cannot be talked down: final = max(floor, model) on SIGN_OFF <
SIGN_OFF_WITH_NOTES < HOLD. Every number in the memo must trace to a tool call; otherwise the memo
is regenerated once with the offending numbers, then saved with faithfulness_ok = false.
"""

from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Protocol

from tessera_agents.tools.nav import (
    NavData,
    ToolLog,
    get_nav,
    get_open_breaks,
    get_pnl_attribution,
    get_price_exceptions,
)
from tessera_core.numbers.faithfulness import evidence, unsupported

ORDER = ["SIGN_OFF", "SIGN_OFF_WITH_NOTES", "HOLD"]


class MemoWriter(Protocol):
    def write(self, tool_results: dict[str, Any], floor: str, avoid: list[str]) -> dict[str, str]:
        """Returns {"recommendation": ..., "body": ...}; `avoid` lists numbers to drop or source."""
        ...


@dataclass(frozen=True)
class Memo:
    recommendation: str
    floor: str
    body: str
    faithfulness_ok: bool
    unsupported_numbers: list[str]
    evidence: dict[str, str]  # memo number -> tool call id


def floor(
    nav: dict[str, Any],
    attribution: dict[str, Any],
    prices: list[dict[str, Any]],
    breaks: list[dict[str, Any]],
) -> str:
    """The minimum recommendation from tool facts alone (deep dive §6 table)."""
    residual_breach = abs(attribution.get("residual", Decimal(0))) > attribution.get(
        "residual_threshold", Decimal("0.01")
    )
    tolerance_failed = nav.get("tolerance_ok") is False and not nav.get("market_explains", False)
    if residual_breach or tolerance_failed or any(b.get("affects_nav") for b in breaks):
        return "HOLD"
    if prices or any(b.get("material") for b in breaks):
        return "SIGN_OFF_WITH_NOTES"
    return "SIGN_OFF"


def stricter(a: str, b: str) -> str:
    return a if ORDER.index(a) >= ORDER.index(b) else b


def review(data: NavData, writer: MemoWriter, book: str, day: str) -> Memo:
    log = ToolLog()
    nav = get_nav(data, log, book, day)
    attribution = get_pnl_attribution(data, log, book, day) | {
        "residual": nav.get("residual", Decimal(0)),
        "residual_threshold": nav.get("residual_threshold", Decimal("0.01")),
    }
    prices = get_price_exceptions(data, log, day)
    breaks = get_open_breaks(data, log, book, day)
    minimum = floor(nav, attribution, prices, breaks)
    draft = writer.write(log.results, minimum, avoid=[])
    bad = unsupported(draft["body"], log.values)
    if bad:  # one regeneration, told exactly which numbers have no source
        draft = writer.write(log.results, minimum, avoid=[n.text for n in bad])
        bad = unsupported(draft["body"], log.values)
    return Memo(
        stricter(minimum, draft["recommendation"]),
        minimum,
        draft["body"],
        not bad,
        [n.text for n in bad],
        evidence(draft["body"], log.values),
    )

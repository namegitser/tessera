"""Read-only break tools over the lakehouse (P10 deep dive §7): the live Hypotheses and Evidence
for the break graph. The same tables recon reads, at their current knowledge (is_current)."""

from datetime import date
from typing import Any

from spark_jobs.engines.recon.cause_hints import SplitAction, UnsettledTrade
from tessera_agents.graphs.break_investigation import Break

PROVABLE = ["TIMING", "MISSED_CORP_ACTION"]  # the causes code can confirm today
QUANTITY_BREAKS = {"QUANTITY", "EXTERNAL_ONLY", "INTERNAL_ONLY"}


class GoldBreakFacts:
    def __init__(self, backend: Any) -> None:
        self.b = backend
        self._hints: dict[str, list[str | None]] = {}

    def open_breaks(self, day: date) -> list[dict[str, Any]]:
        """The day's OPEN position breaks with a quantity difference: the kind the graph can prove
        a cause for. A side with no position (EXTERNAL_ONLY / INTERNAL_ONLY) holds quantity 0."""
        out = []
        for r in self.b.scan("recon.breaks"):
            if (
                r["business_date"] != day
                or r["status"] != "OPEN"
                or r["recon_type"] != "POSITION"
                or r["break_type"] not in QUANTITY_BREAKS
            ):
                continue
            self._hints[r["break_id"]] = [r.get("rule_cause_hint"), r.get("predicted_cause")]
            out.append(
                {
                    "break_id": r["break_id"],
                    "business_date": day.isoformat(),
                    "counterparty_id": r["counterparty_id"],
                    "book_id": r.get("book_id"),
                    "security_id": r.get("security_id"),
                    "our_qty": str(r.get("internal_qty") or 0),
                    "their_qty": str(r.get("external_qty") or 0),
                }
            )
        return sorted(out, key=lambda x: x["break_id"])

    def top2(self, b: Break) -> list[str]:
        """Recon's proven rule hint first, then the classifier's top 2 (ops_mart.fact_break).
        Without any hypothesis, the provable causes: confirmation is code, so trying is free."""
        scored = [
            r
            for r in self.b.scan("ops_mart.fact_break", break_id=b.break_id)
            if r["business_date"] == b.business_date
        ]
        model = (
            [scored[0].get("predicted_cause"), scored[0].get("predicted_cause_2")] if scored else []
        )
        ranked: list[str] = []
        for cause in [*self._hints.get(b.break_id, []), *model]:
            if cause and cause not in ranked:
                ranked.append(cause)
        return ranked[:2] or PROVABLE

    def unsettled_trades(self, b: Break) -> list[UnsettledTrade]:
        return [
            UnsettledTrade(r["trade_id"], r["signed_quantity"], r["trade_date"], r["settle_date"])
            for r in self.b.scan("trading.trades", book_id=b.book_id, security_id=b.security_id)
            if r["is_current"] and r["status"] == "ACTIVE"
        ]

    def splits(self, b: Break) -> list[SplitAction]:
        return [
            SplitAction(r["ca_id"], r["ratio_num"], r["ratio_den"], r["ex_date"])
            for r in self.b.scan("market.corporate_actions", security_id=b.security_id)
            if r["is_current"] and r["action_type"] == "SPLIT"
        ]

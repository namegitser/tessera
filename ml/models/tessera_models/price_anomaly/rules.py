"""Deterministic price-quality rules, run before the model (P08 deep dive §6; blueprint §8.4).

They warn and route to review; they never block NAV (a takeover premium is a real +30% day).
"""

from typing import Any

STALE_DAYS = 3
LARGE_MOVE = 0.20
RANGE_BREACH = 0.25  # design threshold: more than 25% outside the 52-week range


def rule_hits(row: dict[str, Any]) -> list[str]:
    """`sector_moved`: did the security's sector peers move today (else a flat price is normal)."""
    hits = []
    if row["days_unchanged"] >= STALE_DAYS and row["sector_moved"]:
        hits.append("STALE")
    if row["ret_1d"] is not None and abs(row["ret_1d"]) > LARGE_MOVE and not row["ca_flag"]:
        hits.append("LARGE_MOVE")
    if (row["pct_outside_52w"] or 0.0) > RANGE_BREACH:
        hits.append("RANGE")
    return hits

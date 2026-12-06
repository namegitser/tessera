"""The pricing hierarchy (P03 §8 step 1; blueprint §6.7, Domain 6.2).

For each held security on d, the first VALID price from: the configured vendor order for d
(primary, then secondary) -> the most recent earlier valid vendor price, flagged STALE with its age
-> an approved manual price for d (market.price_overrides) -> MISSING. Valid = positive (anomaly
scoring arrives in P08). The source and quality go on every position row and into the NAV pack.
"""

from dataclasses import dataclass
from datetime import date
from decimal import Decimal

MANUAL = "MANUAL"


@dataclass(frozen=True)
class Candidate:
    source: str  # vendor source (e.g. yfinance.us_eod) or MANUAL
    price_date: date
    price: Decimal


def choose_price(
    candidates: list[Candidate], d: date, order: list[str]
) -> tuple[Decimal | None, str | None, str]:
    """(price, source, quality) with quality OK, STALE:<n>d, MANUAL or MISSING."""
    valid = [c for c in candidates if c.price > 0]
    for source in order:
        for c in valid:
            if c.source == source and c.price_date == d:
                return c.price, c.source, "OK"
    earlier = [c for c in valid if c.source in order and c.price_date < d]
    if earlier:  # most recent first; on the same date the vendor order decides
        best = max(earlier, key=lambda c: (c.price_date, -order.index(c.source)))
        return best.price, best.source, f"STALE:{(d - best.price_date).days}d"
    for c in valid:
        if c.source == MANUAL and c.price_date == d:
            return c.price, MANUAL, "MANUAL"
    return None, None, "MISSING"

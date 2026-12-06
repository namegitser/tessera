"""Reconciliation KPIs (blueprint §14.3; P05 deep dive §11): exact Decimal, no float.

median age of open breaks at EOD (SLO: < 1 business day), ageing buckets (count and USD),
auto-match rate per recon type, share of open breaks explained (rule hint or prediction)
"""

from collections.abc import Iterable
from decimal import Decimal

BUCKETS = ("0", "1", "2-5", "6-20", ">20")


def age_bucket(age_bd: int) -> str:
    if age_bd <= 1:
        return str(age_bd)
    return "2-5" if age_bd <= 5 else "6-20" if age_bd <= 20 else ">20"


def median_age(ages: Iterable[int]) -> Decimal | None:
    """Median as Decimal (statistics.median would return a float for an even count)."""
    s = sorted(ages)
    if not s:
        return None
    mid = len(s) // 2
    return Decimal(s[mid]) if len(s) % 2 else (Decimal(s[mid - 1]) + Decimal(s[mid])) / 2


def slo_met(ages: Iterable[int]) -> bool:
    m = median_age(ages)
    return m is None or m < 1  # "< 1 business day": a median of exactly 1 misses


def ageing(rows: Iterable[tuple[int, Decimal]]) -> dict[str, tuple[int, Decimal]]:
    """(age_bd, abs_diff_base) of open breaks -> bucket -> (count, USD total)."""
    out = {b: (0, Decimal(0)) for b in BUCKETS}
    for age, usd in rows:
        n, total = out[age_bucket(age)]
        out[age_bucket(age)] = (n + 1, total + usd)
    return out


def rate(part: int, whole: int) -> Decimal | None:
    """part / whole to 4 dp (auto-match rate, share explained); None when nothing was compared."""
    return None if whole == 0 else (Decimal(part) / Decimal(whole)).quantize(Decimal("0.0001"))

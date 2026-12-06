"""The knowledge cut-off k(D) of business date D (ADR 0013).

NAV for D is struck the next morning, after both markets have closed: k(D) = D+1 07:00 IST
= D+1 01:30 UTC. "As known at k" = every fact with known_from <= k < known_to.
"""

from datetime import UTC, date, datetime, time, timedelta

CUTOFF_UTC = time(1, 30)  # 07:00 Asia/Kolkata; India has no daylight saving, so it never moves


def cutoff(business_date: date) -> datetime:
    """k(D) as a UTC instant, e.g. 2026-03-16 -> 2026-03-17 01:30 UTC."""
    return datetime.combine(business_date + timedelta(days=1), CUTOFF_UTC, tzinfo=UTC)

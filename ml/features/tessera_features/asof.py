"""Knowledge time for features (P08 deep dive §1).

A feature for business date D may use only what Tessera knew at the cutoff k(D) (ADR 0013:
D+1 07:00 IST). Bitemporal silver tables are filtered with spark_jobs.common.bitemporal.as_of in
the Spark job; the helpers here cover event logs such as recon.break_history, which have one
timestamp per event instead of known_from / known_to.
"""

from datetime import datetime

from tessera_core.knowledge import cutoff

__all__ = ["CLOSED_STATUSES", "cutoff", "open_at", "status_at"]

CLOSED_STATUSES = frozenset({"RESOLVED", "AUTO_CLEARED"})


def status_at(events: list[tuple[datetime, str]], k: datetime) -> str | None:
    """Status after the latest event with event_ts <= k; None if nothing was known yet."""
    known = [e for e in events if e[0] <= k]
    return max(known)[1] if known else None


def open_at(events: list[tuple[datetime, str]], k: datetime) -> bool:
    status = status_at(events, k)
    return status is not None and status not in CLOSED_STATUSES

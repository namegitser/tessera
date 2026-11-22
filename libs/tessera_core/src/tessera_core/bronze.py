"""Bronze-zone conventions (docs/conventions.md, decision #68).

Every bronze table is partitioned by `identity(_source), identity(_ingest_date)`, where
`_ingest_date` is the UTC date of `_received_at`. This module is the only place that date
is computed, so no job can accidentally use local time.
"""

from datetime import UTC, date, datetime


def ingest_date(received_at: datetime) -> date:
    """UTC calendar date of a timezone-aware receipt timestamp."""
    if received_at.tzinfo is None or received_at.utcoffset() is None:
        raise ValueError("received_at must be timezone-aware (UTC everywhere in storage)")
    return received_at.astimezone(UTC).date()

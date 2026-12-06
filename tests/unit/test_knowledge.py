"""k(D) = D+1 07:00 IST = D+1 01:30 UTC (ADR 0013)."""

from datetime import UTC, date, datetime
from zoneinfo import ZoneInfo

from tessera_core.knowledge import cutoff


def test_cutoff_is_next_morning_0700_india() -> None:
    k = cutoff(date(2026, 3, 16))

    assert k == datetime(2026, 3, 17, 1, 30, tzinfo=UTC)
    assert k.astimezone(ZoneInfo("Asia/Kolkata")).strftime("%Y-%m-%d %H:%M") == "2026-03-17 07:00"


def test_cutoff_crosses_month_end() -> None:
    assert cutoff(date(2026, 3, 31)) == datetime(2026, 4, 1, 1, 30, tzinfo=UTC)

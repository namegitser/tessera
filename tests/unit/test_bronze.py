"""Spec for tessera_core.bronze: bronze metadata convention (docs/conventions.md, #68)."""

from datetime import UTC, date, datetime, timedelta, timezone

import pytest

from tessera_core.bronze import ingest_date

IST = timezone(timedelta(hours=5, minutes=30))


def test_ingest_date_is_utc_date() -> None:
    assert ingest_date(datetime(2026, 11, 22, 13, 5, tzinfo=UTC)) == date(2026, 11, 22)


def test_ingest_date_converts_to_utc_first() -> None:
    # 01:00 IST on the 23rd is still 19:30 UTC on the 22nd: the classic off-by-one-day bug
    assert ingest_date(datetime(2026, 11, 23, 1, 0, tzinfo=IST)) == date(2026, 11, 22)


def test_ingest_date_rejects_naive_datetime() -> None:
    with pytest.raises(ValueError):
        ingest_date(datetime(2026, 11, 22, 13, 5))  # noqa: DTZ001  (naive on purpose)

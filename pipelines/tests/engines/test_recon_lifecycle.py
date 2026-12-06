"""P05 steps 16-17: break identity, auto-clear, ageing, human moves, KPIs (doc examples)."""

from datetime import UTC, date, datetime
from decimal import Decimal

import pytest

from spark_jobs.engines.recon.kpis import age_bucket, ageing, median_age, rate, slo_met
from spark_jobs.engines.recon.lifecycle import (
    KnownBreak,
    Tracked,
    break_id_for,
    run_lifecycle,
    transition,
)
from spark_jobs.engines.recon.model import Break

D1, D2 = date(2026, 3, 16), date(2026, 3, 17)
TS = datetime(2026, 3, 18, 1, 30, tzinfo=UTC)


def brk(key: str) -> Break:
    return Break(
        "POSITION",
        "QUANTITY",
        key,
        "PB-ALPHA",
        "PBA-TSR-USLS",
        "TSR-USLS",
        None,
        "USD",
        Decimal(1),
        Decimal(1),
    )


B1, B2, B3 = (
    "POSITION|PB-ALPHA|PBA-TSR-USLS|A",
    "POSITION|PB-ALPHA|PBA-TSR-USLS|B",
    "CASH_MOVEMENT|PB-ALPHA|PBA-TSR-USLS|DIV-A",
)


def known(tracked: list[Tracked]) -> list[KnownBreak]:
    return [KnownBreak(t.break_id, t.brk.natural_key, t.status, t.first_seen_date) for t in tracked]


def test_golden_breaks_auto_clear_next_day_and_b3_ages() -> None:
    day1, cleared1, events1 = run_lifecycle([brk(B1), brk(B2), brk(B3)], [], {}, {}, D1, TS)
    assert cleared1 == [] and [e.to_status for e in events1] == ["OPEN"] * 3
    assert all(t.age_bd == 0 and t.status == "OPEN" for t in day1)

    # 03-17: the broker settled A and applied the split; only B3 remains.
    day2, cleared2, events2 = run_lifecycle([brk(B3)], known(day1), {}, {}, D2, TS)
    ids = {t.brk.natural_key: t.break_id for t in day1}
    assert [(e.break_id, e.to_status, e.business_date) for e in events2] == [
        (ids[B1], "AUTO_CLEARED", D2),
        (ids[B2], "AUTO_CLEARED", D2),
    ]
    assert [k.break_id for k in cleared2] == [ids[B1], ids[B2]]
    [b3] = day2
    assert (b3.break_id, b3.status, b3.age_bd, b3.first_seen_date) == (ids[B3], "OPEN", 1, D1)

    # A re-run of 03-17 gives the same events (the writer inserts nothing new) and still reports
    # B1/B2 as cleared today, even though history now says AUTO_CLEARED.
    after = {ids[B1]: "AUTO_CLEARED", ids[B2]: "AUTO_CLEARED"}
    _, cleared_again, events_again = run_lifecycle([brk(B3)], known(day1), {}, after, D2, TS)
    assert (cleared_again, events_again) == (cleared2, events2)


def test_a_persons_move_survives_an_engine_rerun() -> None:
    day1, _, _ = run_lifecycle([brk(B1)], [], {}, {}, D1, TS)
    bid = day1[0].break_id
    again, _, events = run_lifecycle([brk(B1)], [], {}, {bid: "INVESTIGATING"}, D1, TS)
    assert again[0].status == "INVESTIGATING"
    assert [e.to_status for e in events] == ["OPEN"]  # the same engine event, already written


def test_a_resolved_break_that_reappears_is_a_new_break() -> None:
    day1, _, _ = run_lifecycle([brk(B1)], [], {}, {}, D1, TS)
    old = day1[0].break_id
    day2, cleared, _ = run_lifecycle([brk(B1)], known(day1), {}, {old: "RESOLVED"}, D2, TS)
    assert cleared == []  # resolved by a person: nothing to auto-clear
    assert day2[0].break_id == break_id_for(B1, D2) != old
    assert day2[0].reopened_from == old and day2[0].age_bd == 0


def test_people_moves_and_the_human_only_resolve() -> None:
    assert (
        transition("x", "OPEN", "INVESTIGATING", "agent:recon", D1, TS).to_status == "INVESTIGATING"
    )
    assert transition("x", "PROPOSED_FIX", "RESOLVED", "user:kavita", D1, TS).actor == "user:kavita"
    with pytest.raises(ValueError, match="only a human"):
        transition("x", "PROPOSED_FIX", "RESOLVED", "agent:recon", D1, TS)
    with pytest.raises(ValueError, match="not an allowed move"):
        transition("x", "OPEN", "RESOLVED", "user:kavita", D1, TS)
    with pytest.raises(ValueError, match="engine"):
        transition("x", "OPEN", "INVESTIGATING", "engine", D1, TS)


def test_kpis_from_the_doc() -> None:
    assert (median_age([0, 0, 0, 0, 1, 3, 12]), slo_met([0, 0, 0, 0, 1, 3, 12])) == (
        Decimal(0),
        True,
    )
    assert (median_age([0, 0, 1, 1, 2, 5, 12]), slo_met([0, 0, 1, 1, 2, 5, 12])) == (
        Decimal(1),
        False,
    )
    assert median_age([0, 1]) == Decimal("0.5")
    assert [age_bucket(a) for a in (0, 1, 2, 5, 6, 20, 21)] == [
        "0",
        "1",
        "2-5",
        "2-5",
        "6-20",
        "6-20",
        ">20",
    ]
    assert ageing([(0, Decimal("10")), (3, Decimal("5")), (4, Decimal("1"))])["2-5"] == (
        2,
        Decimal("6"),
    )
    assert rate(199, 200) == Decimal("0.9950") and rate(0, 0) is None

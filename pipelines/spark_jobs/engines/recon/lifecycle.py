"""Break identity, lifecycle and ageing (blueprint §6.6; P05 deep dive §11, §12).

    OPEN -> INVESTIGATING -> PROPOSED_FIX -> RESOLVED      (people; RESOLVED by a HUMAN only)
            PROPOSED_FIX -> INVESTIGATING                  (approver rejects)
    any non-terminal -> AUTO_CLEARED                       (engine: the break is absent today)

Identity: a break found today whose natural key had a NON-terminal break yesterday keeps that
break_id and first_seen_date (so it can age); otherwise break_id = uuid5(natural_key | today).
Status carry-forward: today's status is the latest status in break_history for the id, so a
human's INVESTIGATING survives an engine re-run. Engine events are keyed (break_id, date,
to_status, actor): a re-run produces the same events, and the writer inserts only new ones.
"""

import uuid
from dataclasses import dataclass
from datetime import date, datetime

from spark_jobs.engines.recon.model import Break, business_days_between

NAMESPACE = uuid.UUID("6f1c2a52-6a8e-5d0b-9c43-7e0b5a1d2f10")  # fixed: ids must never change
NON_TERMINAL = ("OPEN", "INVESTIGATING", "PROPOSED_FIX")
TERMINAL = ("RESOLVED", "AUTO_CLEARED")
PEOPLE_MOVES = {
    ("OPEN", "INVESTIGATING"),
    ("INVESTIGATING", "PROPOSED_FIX"),
    ("PROPOSED_FIX", "INVESTIGATING"),
    ("PROPOSED_FIX", "RESOLVED"),
}


@dataclass(frozen=True)
class KnownBreak:
    """A break from yesterday's snapshot (or earlier history)."""

    break_id: str
    natural_key: str
    status: str  # as of the snapshot
    first_seen_date: date


@dataclass(frozen=True)
class Event:
    break_id: str
    business_date: date
    event_ts: datetime
    from_status: str | None
    to_status: str
    actor: str
    reason_code: str | None = None
    resolution_code: str | None = None
    note: str | None = None


@dataclass(frozen=True)
class Tracked:
    """Today's lifecycle fields for one break."""

    brk: Break
    break_id: str
    status: str
    first_seen_date: date
    age_bd: int
    reopened_from: str | None


def break_id_for(natural_key: str, first_seen: date) -> str:
    return str(uuid.uuid5(NAMESPACE, f"{natural_key}|{first_seen.isoformat()}"))


def run_lifecycle(
    today: list[Break],
    yesterday: list[KnownBreak],
    last_terminal: dict[str, str],
    latest_status: dict[str, str],
    business_date: date,
    event_ts: datetime,
) -> tuple[list[Tracked], list[KnownBreak], list[Event]]:
    """Attach ids/status/age to today's breaks; return them, the breaks cleared today, and the
    engine events. `last_terminal`: natural_key -> id of its latest terminal break (reopening);
    `latest_status`: break_id -> latest status in history up to today (human moves included)."""
    open_yesterday = {k.natural_key: k for k in yesterday if k.status in NON_TERMINAL}
    tracked: list[Tracked] = []
    events: list[Event] = []
    for b in sorted(today, key=lambda b: b.natural_key):
        prev = open_yesterday.get(b.natural_key)
        carried = prev and latest_status.get(prev.break_id, prev.status) in NON_TERMINAL
        if prev is not None and carried:
            status = latest_status.get(prev.break_id, prev.status)
            first, bid, reopened = prev.first_seen_date, prev.break_id, None
        else:  # new today (or resolved by a person since yesterday, yet still there: a reopening)
            first, bid = business_date, break_id_for(b.natural_key, business_date)
            reopened = prev.break_id if prev is not None else last_terminal.get(b.natural_key)
            status = latest_status.get(bid, "OPEN")  # a same-day re-run keeps a person's move
            events.append(Event(bid, business_date, event_ts, None, "OPEN", "engine", "NEW_BREAK"))
        tracked.append(
            Tracked(b, bid, status, first, business_days_between(first, business_date), reopened)
        )
    today_keys = {b.natural_key for b in today}
    cleared = []
    for k in sorted(open_yesterday.values(), key=lambda k: k.natural_key):
        current = latest_status.get(k.break_id, k.status)
        # Open yesterday and already AUTO_CLEARED as of today means a previous run of TODAY
        # cleared it: a re-run must report it again (same event, which the writer skips).
        if k.natural_key not in today_keys and (
            current in NON_TERMINAL or current == "AUTO_CLEARED"
        ):
            cleared.append(k)
            events.append(
                Event(
                    k.break_id,
                    business_date,
                    event_ts,
                    current if current in NON_TERMINAL else k.status,
                    "AUTO_CLEARED",
                    "engine",
                    "ABSENT_ON_RERUN",
                )
            )
    return tracked, cleared, events


def transition(
    break_id: str,
    current: str,
    to_status: str,
    actor: str,
    business_date: date,
    event_ts: datetime,
    note: str | None = None,
    resolution_code: str | None = None,
) -> Event:
    """A person's or agent's move (the ops console and `tessera-recon transition` call this).
    Agents may investigate and propose; only a human resolves (agents never write to the books)."""
    if actor == "engine":
        raise ValueError("the engine only opens and auto-clears breaks")
    if (current, to_status) not in PEOPLE_MOVES:
        raise ValueError(f"{current} -> {to_status} is not an allowed move")
    if to_status == "RESOLVED" and actor.startswith("agent:"):
        raise ValueError("only a human may resolve a break")
    return Event(
        break_id,
        business_date,
        event_ts,
        current,
        to_status,
        actor,
        "MANUAL",
        resolution_code,
        note,
    )

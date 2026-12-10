"""Training labels for the break classifier (P08 deep dive §2; ADR 0017 amendment).

The ONLY module under ml/ allowed to see the simulator's answer key. It runs offline (make
ml-labels, as the read-only sim_eval role) and never inside a DAG;
tests/unit/test_fault_log_isolation fails CI if scoring or DAG code imports it.

One label per break, first match wins: an injected fault (SIM_FAULT), else an analyst resolution
code (ANALYST), else recon's proven TIMING hint (TIMING_RULE). Breaks with none stay unlabelled.
SIM_FAULT and TIMING_RULE labels are known once the date's recon is in, at k(D).
"""

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal

from tessera_core.knowledge import cutoff
from tessera_features.break_features import BreakRow

FAULT_CLASS = {
    "PB_QTY_MISMATCH": "BOOKING_ERROR",
    "PB_MISSING_POSITION": "BOOKING_ERROR",
    "PB_PRICE_MISMATCH": "PRICE_SOURCE",
    "PB_SPLIT_NOT_APPLIED": "MISSED_CORP_ACTION",
}


@dataclass(frozen=True)
class Fault:
    business_date: date
    fault_type: str
    target_key: str  # account|security for position faults


@dataclass(frozen=True)
class Label:
    break_id: str
    business_date: date
    label: str
    label_source: str
    label_known_from: datetime


def label_breaks(
    breaks: list[BreakRow], faults: list[Fault], analyst: dict[str, tuple[str, datetime]]
) -> list[Label]:
    by_key = {
        (f.business_date, f.target_key): FAULT_CLASS[f.fault_type]
        for f in faults
        if f.fault_type in FAULT_CLASS
    }
    out = []
    for b in breaks:
        k = cutoff(b.business_date)
        fault = by_key.get((b.business_date, f"{b.account_id}|{b.security_id}"))
        if fault is not None and b.security_id is not None:
            out.append(Label(b.break_id, b.business_date, fault, "SIM_FAULT", k))
        elif b.break_id in analyst:
            code, at = analyst[b.break_id]
            out.append(Label(b.break_id, b.business_date, code, "ANALYST", at))
        elif b.rule_cause_hint == "TIMING":
            out.append(Label(b.break_id, b.business_date, "TIMING", "TIMING_RULE", k))
    return out


def load_faults(start: date, end: date, sim_eval_password: str) -> list[Fault]:  # pragma: no cover
    """Position faults injected between start and end, read as the read-only sim_eval role (the
    same login as tests/faults/catch_rate.py; ADR 0017)."""
    import psycopg

    with psycopg.connect(f"postgresql://sim_eval:{sim_eval_password}@localhost:5432/sim") as conn:
        rows = conn.execute(
            "SELECT business_date, fault_type, coalesce(target_key, '') FROM sim.fault_log"
            " WHERE business_date BETWEEN %s AND %s AND fault_type = ANY(%s)",
            (start, end, list(FAULT_CLASS)),
        ).fetchall()
    return [Fault(*r) for r in rows]


BREACH_WINDOW_QUARTERS = 2


def borrower_label(
    as_of: date, quarters: list[tuple[date, Decimal, datetime]]
) -> tuple[bool, datetime | None]:
    """Covenant breach (headroom < 0) in a quarter ending in the next two quarters after as_of.

    `quarters` = (period_end, headroom_pct, known_from) of every reported quarter, from the final
    view of the table: labels may look forward, features never do. A breach is known when its
    financials arrived. No breach: known once both quarters are reported, else None (window open).
    """
    ahead = sorted(q for q in quarters if as_of < q[0])[:BREACH_WINDOW_QUARTERS]
    ahead = [q for q in ahead if (q[0] - as_of).days <= 92 * BREACH_WINDOW_QUARTERS]
    breach = [q for q in ahead if q[1] < 0]
    if breach:
        return True, min(q[2] for q in breach)
    return False, (max(q[2] for q in ahead) if len(ahead) == BREACH_WINDOW_QUARTERS else None)

"""Arithmetic faults on the STATED values only (P10 deep dive §1, step 4).

About 3% of notices (config/sim/faults.yaml NOTICE_WRONG_ARITHMETIC) get exactly one fault of the
kinds an agent bank really makes: a day count off by one (worked example B), a 365 basis, the
spread left out of the interest, or two transposed digits. The truth is untouched; the fault is
logged to the hidden sim.fault_log with true and stated values.
"""

from decimal import Decimal
from typing import Any

from loan_notices.ground_truth import Notice
from tessera_core.credit.daycount import interest
from tessera_faults import Drawer

FAULT = "NOTICE_WRONG_ARITHMETIC"
TARGET = {
    "rate_reset": "interest_amount",
    "drawdown": "principal_after",
    "repayment": "principal_after",
    "fee": "amount",
    "pik": "new_principal",
}


def transpose(value: Decimal) -> Decimal:
    """Swap the first two different adjacent digits of the integer part (14,281.94 -> 41,281.94)."""
    text = f"{value:.2f}"
    whole, cents = text.split(".")
    for i in range(len(whole) - 1):
        if whole[i] != whole[i + 1] and whole[i].isdigit() and whole[i + 1].isdigit():
            swapped = whole[:i] + whole[i + 1] + whole[i] + whole[i + 2 :]
            return Decimal(f"{swapped}.{cents}")
    return value + Decimal("9.00")  # all digits equal: still a wrong figure


def wrong_value(n: Notice, kind: str) -> Decimal:
    t = n.true
    if n.notice_type == "rate_reset" and kind == "DAY_COUNT_OFF_BY_ONE":
        return interest(t["principal"], t["all_in_rate"], t["days"] + 1)
    if n.notice_type == "rate_reset" and kind == "BASIS_365":
        return interest(t["principal"], t["all_in_rate"], t["days"], "ACT/365")
    if n.notice_type == "rate_reset" and kind == "SPREAD_OMITTED":
        return interest(t["principal"], max(t["ref_rate"], t["floor"]), t["days"])
    return transpose(t[TARGET[n.notice_type]])


def kinds_for(notice_type: str) -> list[str]:
    if notice_type == "rate_reset":
        return ["DAY_COUNT_OFF_BY_ONE", "BASIS_365", "SPREAD_OMITTED", "TRANSPOSED_DIGITS"]
    return ["TRANSPOSED_DIGITS"]


def inject(n: Notice, drawer: Drawer, key: str) -> dict[str, Any] | None:
    """Maybe apply one fault to n.stated; returns the fault record (logged once the id is known)."""
    if not drawer.fires(FAULT, key):
        return None
    kind = drawer.choice(FAULT, key, kinds_for(n.notice_type))
    field_name = TARGET[n.notice_type]
    stated = wrong_value(n, kind)
    n.stated[field_name] = stated
    n.fault = {
        "kind": kind,
        "field": field_name,
        "true_value": str(n.true[field_name]),
        "stated_value": str(stated),
    }
    return n.fault

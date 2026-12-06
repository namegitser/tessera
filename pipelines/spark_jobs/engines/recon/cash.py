"""Cash reconciliation (P05 deep dive §10): balances, then movements in tiers.

Balances: key (counterparty, account, currency); matched if |difference| <= USD 1.00 equivalent.
Movements: each tier only sees rows no earlier tier matched.
    1  exact reference (the broker echoes our settlement or trade reference)
    2  exact (account, currency, amount, value_date)
    3  the same with value_date within +-N business days -> MATCHED_DATE_TOLERANCE
    -  leftovers are one-sided breaks. A fund movement expected AFTER the business date with no
       counterpart is a TIMING break (e.g. a dividend receivable before its pay date).
Ties inside a tier are broken by sorted ids, so the pairing is deterministic.
"""

from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import date
from decimal import Decimal

from spark_jobs.engines.recon.model import Break, business_days_between, natural_key, to_base


@dataclass(frozen=True)
class CashBalance:
    counterparty_id: str
    account_id: str
    book_id: str | None
    currency: str
    amount: Decimal


@dataclass(frozen=True)
class Movement:
    movement_id: str  # fund: journal/entitlement id; broker: its row reference or a line id
    counterparty_id: str
    account_id: str
    book_id: str | None
    currency: str
    amount: Decimal  # signed: + money in
    value_date: date
    reference: str  # "" when not sent


def match_balances(
    internal: list[CashBalance],
    external: list[CashBalance],
    tol_base: Decimal,
    fx: dict[str, Decimal],
) -> list[Break]:
    def key(b: CashBalance) -> tuple[str, str, str]:
        return (b.counterparty_id, b.account_id, b.currency)

    fund, ext = {key(b): b for b in internal}, {key(b): b for b in external}
    breaks = []
    for k in sorted(fund.keys() | ext.keys()):
        i, e = fund.get(k), ext.get(k)
        diff = (i.amount if i else Decimal(0)) - (e.amount if e else Decimal(0))
        if i is not None and e is not None and abs(to_base(diff, fx[k[2]])) <= tol_base:
            continue
        side = i or e
        assert side is not None  # noqa: S101 (a key comes from at least one side)
        breaks.append(
            Break(
                recon_type="CASH_BALANCE",
                break_type="AMOUNT" if i and e else "INTERNAL_ONLY" if i else "EXTERNAL_ONLY",
                natural_key=natural_key("CASH_BALANCE", k[0], k[1], k[2]),
                counterparty_id=k[0],
                account_id=k[1],
                book_id=side.book_id,
                security_id=None,
                currency=k[2],
                diff_local=diff,
                fx_rate=fx[k[2]],
                internal_amount_local=i.amount if i else None,
                external_amount_local=e.amount if e else None,
            )
        )
    return breaks


@dataclass(frozen=True)
class MovementMatch:
    internal_id: str
    external_id: str
    tier: str  # REFERENCE, EXACT, MATCHED_DATE_TOLERANCE


def match_movements(
    internal: list[Movement],
    external: list[Movement],
    window_bd: int,
    fx: dict[str, Decimal],
    business_date: date,
) -> tuple[list[MovementMatch], list[Break]]:
    fund = sorted(internal, key=lambda m: m.movement_id)
    ext = sorted(external, key=lambda m: m.movement_id)
    used_i: set[str] = set()
    used_e: set[str] = set()
    matches: list[MovementMatch] = []

    def same_money(i: Movement, e: Movement) -> bool:
        return (i.account_id, i.currency, i.amount) == (e.account_id, e.currency, e.amount)

    def gap(a: date, b: date) -> int:
        return max(business_days_between(a, b), business_days_between(b, a))

    tiers: list[tuple[str, Callable[[Movement, Movement], bool]]] = [
        ("REFERENCE", lambda i, e: i.reference != "" and i.reference == e.reference),
        ("EXACT", lambda i, e: same_money(i, e) and i.value_date == e.value_date),
        (
            "MATCHED_DATE_TOLERANCE",
            lambda i, e: same_money(i, e) and gap(i.value_date, e.value_date) <= window_bd,
        ),
    ]
    for tier, fits in tiers:
        for i in fund:
            if i.movement_id in used_i:
                continue
            e_match = next((e for e in ext if e.movement_id not in used_e and fits(i, e)), None)
            if e_match is not None:
                used_i.add(i.movement_id)
                used_e.add(e_match.movement_id)
                matches.append(MovementMatch(i.movement_id, e_match.movement_id, tier))

    breaks = []
    for m, internal_side in [(m, True) for m in fund if m.movement_id not in used_i] + [
        (m, False) for m in ext if m.movement_id not in used_e
    ]:
        b = Break(
            recon_type="CASH_MOVEMENT",
            break_type="INTERNAL_ONLY" if internal_side else "EXTERNAL_ONLY",
            natural_key=natural_key(
                "CASH_MOVEMENT",
                m.counterparty_id,
                m.account_id,
                m.reference or f"{m.currency}|{m.amount}|{m.value_date}",
            ),
            counterparty_id=m.counterparty_id,
            account_id=m.account_id,
            book_id=m.book_id,
            security_id=None,
            currency=m.currency,
            diff_local=m.amount if internal_side else -m.amount,
            fx_rate=fx[m.currency],
            internal_amount_local=m.amount if internal_side else None,
            external_amount_local=None if internal_side else m.amount,
        )
        if internal_side and m.value_date > business_date:
            b = replace(
                b,
                rule_cause_hint="TIMING",
                rule_evidence={
                    "movement_id": m.movement_id,
                    "expected_date": m.value_date.isoformat(),
                },
            )
        breaks.append(b)
    return matches, breaks

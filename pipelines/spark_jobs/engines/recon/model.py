"""Shared reconciliation types: tolerances, the break record, base-currency conversion (P05 §8).

Everything here is plain Python over Decimal, so every rule is unit-testable without Spark. The
Spark runner (run_recon.py) only reads inputs, calls these functions and writes the rows.
"""

from dataclasses import dataclass, field
from datetime import date, timedelta
from decimal import ROUND_HALF_EVEN, Decimal
from pathlib import Path
from typing import Any

import yaml

CENT = Decimal("0.01")


@dataclass(frozen=True)
class PositionTolerance:
    qty_abs: Decimal
    px_pct: Decimal
    px_abs: Decimal  # price currency
    mv_abs_base: Decimal  # USD
    mv_pct: Decimal


@dataclass(frozen=True)
class Tolerances:
    version: str
    positions: dict[str, PositionTolerance]  # asset class -> tolerance; "default" always present
    cash_balance_abs_base: Decimal
    movement_window_bd: int
    txn_qty_abs: Decimal
    subset_cap: int
    split_window_bd: int

    def for_class(self, asset_class: str | None) -> PositionTolerance:
        return self.positions.get(asset_class or "default", self.positions["default"])


def load_tolerances(path: Path) -> Tolerances:
    raw: dict[str, Any] = yaml.safe_load(path.read_text(encoding="utf-8"))

    def pos(spec: dict[str, str]) -> PositionTolerance:
        return PositionTolerance(
            *(
                Decimal(str(spec[k]))
                for k in ("qty_abs", "px_pct", "px_abs", "mv_abs_base", "mv_pct")
            )
        )

    return Tolerances(
        str(raw["version"]),
        {name: pos(spec) for name, spec in raw["positions"].items()},
        Decimal(str(raw["cash"]["balance_abs_base"])),
        int(raw["cash"]["movement_value_date_window_bd"]),
        Decimal(str(raw["transactions"]["qty_abs"])),
        int(raw["transactions"]["subset_cap"]),
        int(raw["split_hint_window_bd"]),
    )


def to_base(amount_local: Decimal, fx: Decimal) -> Decimal:
    """Local -> USD with ONE rate (local units per USD, e.g. 84.50 INR): X_USD = X_local / rate.
    Full precision; the caller rounds once, when it writes (half-even to cents)."""
    return amount_local / fx


def business_days_between(start: date, end: date) -> int:
    """Weekdays from start (exclusive) to end (inclusive); 0 if end <= start. Holidays are not
    modelled yet (a fund calendar arrives with reference.calendars)."""
    days, d = 0, start
    while d < end:
        d += timedelta(days=1)
        days += d.weekday() < 5
    return days


@dataclass(frozen=True)
class Break:
    """One row of recon.breaks before lifecycle fields (id, status, age) are attached."""

    recon_type: str  # POSITION, CASH_BALANCE, CASH_MOVEMENT, TRANSACTION
    # QUANTITY, PRICE, MARKET_VALUE, AMOUNT, INTERNAL_ONLY, EXTERNAL_ONLY, UNMAPPED, AMBIGUOUS
    break_type: str
    natural_key: str  # recon_type | counterparty | account | instrument key
    counterparty_id: str
    account_id: str
    book_id: str | None
    security_id: str | None
    currency: str
    diff_local: Decimal  # signed, fund - counterparty
    fx_rate: Decimal
    internal_qty: Decimal | None = None
    external_qty: Decimal | None = None
    internal_price: Decimal | None = None
    external_price: Decimal | None = None
    internal_amount_local: Decimal | None = None
    external_amount_local: Decimal | None = None
    qty_effect_local: Decimal | None = None
    price_effect_local: Decimal | None = None
    rule_cause_hint: str | None = None
    rule_evidence: dict[str, Any] = field(default_factory=dict)

    @property
    def diff_base(self) -> Decimal:
        """Rounded half-even to cents ONCE, here, from the full-precision local difference."""
        return to_base(self.diff_local, self.fx_rate).quantize(CENT, rounding=ROUND_HALF_EVEN)

    @property
    def abs_diff_base(self) -> Decimal:
        return abs(self.diff_base)


def natural_key(recon_type: str, counterparty: str, account: str, instrument: str) -> str:
    return "|".join((recon_type, counterparty, account, instrument))

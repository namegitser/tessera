"""PB-ALPHA files: positions, cash and activity CSVs plus a .done marker (P05 step 4; deep dive §2).

The broker's format, deliberately not the fund's: unsigned quantity with an L/S flag, CUSIP
instead of the internal id, a market value with the broker's sign. Faults are injected per
(account, security) with at most ONE fault per position, tried in a fixed order (MISSING, then
QTY, then PRICE), so the catch-rate oracle stays unambiguous: one fault, one expected break.
PB_SPLIT_NOT_APPLIED happens earlier, in the believed book. SCHEMA_DRIFT (blueprint §3.6) changes
the positions file's header once a month: a renamed column (quantity -> qty) or an added one.
"""

import hashlib
import json
from dataclasses import dataclass, replace
from datetime import date, timedelta
from decimal import ROUND_HALF_EVEN, Decimal
from pathlib import Path

from tessera_faults import Drawer, FaultConfig

CENT = Decimal("0.01")


@dataclass(frozen=True)
class PbPosition:
    account_id: str
    security_id: str
    cusip: str
    ticker: str
    quantity: Decimal  # signed
    price: Decimal
    currency: str


@dataclass(frozen=True)
class InjectedFault:
    fault_type: str
    target_key: str  # account|security
    original: str | None
    injected: str | None


def apply_position_faults(
    rows: list[PbPosition], drawer: Drawer
) -> tuple[list[PbPosition], list[InjectedFault]]:
    out, faults = [], []
    for r in sorted(rows, key=lambda r: (r.account_id, r.security_id)):
        key = f"{r.account_id}|{r.security_id}"
        if drawer.fires("PB_MISSING_POSITION", key):
            faults.append(InjectedFault("PB_MISSING_POSITION", key, str(r.quantity), None))
            continue  # one-sided at the broker
        if drawer.fires("PB_QTY_MISMATCH", key):
            delta = Decimal(
                drawer.magnitude_shares("PB_QTY_MISMATCH", key)
                * drawer.sign("PB_QTY_MISMATCH", key)
            )
            faults.append(
                InjectedFault("PB_QTY_MISMATCH", key, str(r.quantity), str(r.quantity + delta))
            )
            r = replace(r, quantity=r.quantity + delta)
        elif drawer.fires("PB_PRICE_MISMATCH", key):
            u = drawer.magnitude_pct("PB_PRICE_MISMATCH", key) * drawer.sign(
                "PB_PRICE_MISMATCH", key
            )
            price = (r.price * (1 + u)).quantize(CENT, rounding=ROUND_HALF_EVEN)
            if price == r.price:  # a move smaller than half a cent: push it onto the next cent
                price += CENT if u > 0 else -CENT
            faults.append(InjectedFault("PB_PRICE_MISMATCH", key, str(r.price), str(price)))
            r = replace(r, price=price)
        out.append(r)
    return out, faults


def _money(v: Decimal) -> str:
    return str(v.quantize(CENT, rounding=ROUND_HALF_EVEN))


def _qty(v: Decimal) -> str:
    """Plain digits, no trailing zeros: 1000 (normalize() alone prints 1E+3)."""
    return format(v.normalize(), "f")


def drift_kind(cfg: FaultConfig, business_date: date, simulator: str) -> str | None:
    """The SCHEMA_DRIFT kind on this date, or None. Once a month: a day of the month (1-28) is
    drawn per month (a Drawer for the 1st, so every day of the month sees the same draw), moved to
    the next weekday; on that date one of the configured kinds is drawn."""
    spec = cfg.faults.get("SCHEMA_DRIFT", {})
    if not spec.get("enabled", False):
        return None
    month = Drawer(cfg, business_date.replace(day=1), simulator)
    target = business_date.replace(day=month.choice("SCHEMA_DRIFT", "day", list(range(1, 29))))
    while target.weekday() >= 5:  # Saturday, Sunday
        target += timedelta(days=1)
    return (
        month.choice("SCHEMA_DRIFT", "kind", list(spec["kinds"]))
        if business_date == target
        else None
    )


def apply_schema_drift(text: str, kind: str) -> str:
    """RENAME_COLUMN: quantity -> qty in the header. ADD_COLUMN: a trailing accrued_interest."""
    lines = text.splitlines()
    if kind == "RENAME_COLUMN":
        lines[0] = ",".join("qty" if h == "quantity" else h for h in lines[0].split(","))
    else:
        lines = [lines[0] + ",accrued_interest"] + [line + ",0.00" for line in lines[1:]]
    return "\n".join(lines) + "\n"


def positions_csv(business_date: date, rows: list[PbPosition]) -> str:
    lines = [
        "account_id,as_of_date,id_type,id_value,ticker,quantity,long_short,price,price_ccy,market_value"
    ]
    for r in sorted(rows, key=lambda r: (r.account_id, r.security_id)):
        lines.append(
            ",".join(
                [
                    r.account_id,
                    business_date.isoformat(),
                    "CUSIP",
                    r.cusip,
                    r.ticker,
                    _qty(abs(r.quantity)),
                    "S" if r.quantity < 0 else "L",
                    _money(r.price),
                    r.currency,
                    _money(r.quantity * r.price),
                ]
            )
        )
    return "\n".join(lines) + "\n"


def cash_csv(business_date: date, rows: list[tuple[str, str, str, Decimal, date, str, str]]) -> str:
    """(account, record_type BAL|MOV, currency, amount, value_date, movement_type, reference)."""
    lines = ["account_id,as_of_date,record_type,currency,amount,value_date,movement_type,reference"]
    for account, rtype, ccy, amount, value_date, mtype, ref in rows:
        lines.append(
            ",".join(
                [
                    account,
                    business_date.isoformat(),
                    rtype,
                    ccy,
                    _money(amount),
                    value_date.isoformat(),
                    mtype,
                    ref,
                ]
            )
        )
    return "\n".join(lines) + "\n"


def txn_csv(rows: list[dict[str, str]]) -> str:
    header = (
        "account_id,trade_date,settle_date,client_ref,broker_ref,id_type,id_value,side,quantity,"
        "price,commission,net_amount,currency"
    )
    return "\n".join([header] + [",".join(r[c] for c in header.split(",")) for r in rows]) + "\n"


def write_delivery(
    folder: Path,
    business_date: date,
    positions: list[PbPosition],
    cash_rows: list[tuple[str, str, str, Decimal, date, str, str]],
    txn_rows: list[dict[str, str]],
    pos_drift: str | None = None,
) -> list[Path]:
    """Write the three CSVs, then the .done marker listing them (written LAST, by convention).
    A drifted positions file is listed with its own checksum: the broker sends it consistently."""
    d8 = business_date.strftime("%Y%m%d")
    pos = positions_csv(business_date, positions)
    contents = {
        f"PB_ALPHA_POS_{d8}.csv": apply_schema_drift(pos, pos_drift) if pos_drift else pos,
        f"PB_ALPHA_CASH_{d8}.csv": cash_csv(business_date, cash_rows),
        f"PB_ALPHA_TXN_{d8}.csv": txn_csv(txn_rows),
    }
    paths = []
    for name, text in contents.items():
        path = folder / name
        path.write_bytes(text.encode("ascii"))
        paths.append(path)
    marker = {
        "counterparty": "PB-ALPHA",
        "business_date": business_date.isoformat(),
        "files": [
            {
                "name": p.name,
                "sha256": hashlib.sha256(p.read_bytes()).hexdigest(),
                "rows": p.read_text().count("\n") - 1,
            }
            for p in paths
        ],
    }
    (folder / f"PB_ALPHA_{d8}.done").write_text(json.dumps(marker, sort_keys=True) + "\n")
    return paths

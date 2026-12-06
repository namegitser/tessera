"""CUST-BHARAT fixed-width statement writer (P05 step 4).

Layout: contracts/files/cust_bharat_statement.v1.yaml.
H header, one D per holding, one C per cash account, T trailer with the record count (D + C) and the
signed hash total of D quantities: the control totals the parser checks to catch truncated files.
"""

from dataclasses import dataclass
from datetime import date
from decimal import Decimal

from tessera_core.fixed_width import format_implied

COUNTERPARTY = "CUST-BHARAT"


@dataclass(frozen=True)
class Holding:
    account: str
    isin: str
    quantity: Decimal  # signed
    price: Decimal
    currency: str


def statement_lines(
    business_date: date, holdings: list[Holding], cash: list[tuple[str, str, Decimal]]
) -> list[str]:
    """The statement as lines (no newlines): H, D..., C..., T."""
    d8 = business_date.strftime("%Y%m%d")
    lines = [f"H{COUNTERPARTY:<12}{d8}001"]
    for h in sorted(holdings, key=lambda h: (h.account, h.isin)):
        lines.append(
            f"D{h.account:<12}{h.isin:<12}{format_implied(h.quantity, 18, 4, signed=True)}"
            f"{format_implied(h.price, 15, 4, signed=False)}{h.currency}{d8}"
        )
    for account, currency, balance in sorted(cash):
        lines.append(f"C{account:<12}{currency}{format_implied(balance, 18, 4, signed=True)}{d8}")
    hash_total = sum((h.quantity for h in holdings), Decimal(0))
    lines.append(
        f"T{len(holdings) + len(cash):09d}{format_implied(hash_total, 18, 4, signed=True)}"
    )
    return lines

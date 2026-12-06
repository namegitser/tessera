"""Borrower financials workbooks, one per loan per quarter (P05 step 6; deep dive §4).

Three sheets (Income Statement, Balance Sheet, Compliance) with merged title cells and thousands
formats, like a real borrower pack. Every value is written as a VALUE: openpyxl writes no cached
formula results, so a reader using data_only=True would get None for formula cells.
The trajectory is deterministic per (loan, quarter). The reported leverage and cover are rounded to
2 dp from the components; the parser recomputes them and flags any difference.
"""

import csv
import hashlib
import random
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

from openpyxl import Workbook
from openpyxl.styles import Font

REQUIRED = {
    "Income Statement": ["Revenue", "LTM EBITDA", "LTM Interest Expense"],
    "Balance Sheet": ["Total Debt", "Cash"],
    "Compliance": [
        "Reported Leverage",
        "Maximum Leverage",
        "Reported Interest Cover",
        "Minimum Interest Cover",
    ],
}
TWO_DP = Decimal("0.01")


def _rng(loan_id: str, quarter: str) -> random.Random:
    seed = int.from_bytes(hashlib.sha256(f"{loan_id}|{quarter}".encode()).digest()[:8], "big")
    return random.Random(seed)  # noqa: S311 (simulation sampling, not cryptography)


def financials(loan: dict[str, str], quarter: str) -> dict[str, dict[str, Decimal]]:
    """One borrower's numbers (whole currency units; ratios to 2 dp)."""
    r = _rng(loan["loan_id"], quarter)
    principal = Decimal(loan["principal"])
    debt = principal * r.randint(8, 30)  # the fund's loan is one slice of the borrower's debt
    leverage = Decimal(r.randint(250, 560)) / 100  # 2.50x .. 5.60x
    ebitda = (debt / leverage).quantize(Decimal(1), rounding=ROUND_HALF_UP)
    rate = Decimal("0.043") + Decimal(loan["spread_bp"]) / 10000  # SOFR ~4.3% + spread
    interest = (debt * rate).quantize(Decimal(1), rounding=ROUND_HALF_UP)
    revenue = ebitda * r.randint(4, 9)
    cash = (debt * Decimal(r.randint(3, 15)) / 100).quantize(Decimal(1))
    return {
        "Income Statement": {
            "Revenue": revenue,
            "LTM EBITDA": ebitda,
            "LTM Interest Expense": interest,
        },
        "Balance Sheet": {"Total Debt": debt, "Cash": cash},
        "Compliance": {
            "Reported Leverage": (debt / ebitda).quantize(TWO_DP, rounding=ROUND_HALF_UP),
            "Maximum Leverage": Decimal("5.00"),
            "Reported Interest Cover": (ebitda / interest).quantize(TWO_DP, rounding=ROUND_HALF_UP),
            "Minimum Interest Cover": Decimal("2.00"),
        },
    }


def write_workbook(loan: dict[str, str], quarter: str, out: Path) -> Path:
    wb = Workbook()
    wb.remove(wb.active)
    for sheet, values in financials(loan, quarter).items():
        ws = wb.create_sheet(sheet)
        ws["A1"] = f"{loan['borrower']} - {sheet} ({quarter})"
        ws["A1"].font = Font(bold=True, size=13)
        ws.merge_cells("A1:C1")  # merged title, as in real borrower packs
        ws["A2"] = f"Currency: {loan['currency']}"
        for i, (label, value) in enumerate(values.items(), start=4):
            ws.cell(row=i, column=1, value=label)
            is_ratio = sheet == "Compliance"
            cell = ws.cell(row=i, column=2, value=float(value) if is_ratio else int(value))
            cell.number_format = "0.00" if is_ratio else "#,##0"
        ws.column_dimensions["A"].width = 28
        ws.column_dimensions["B"].width = 18
    path = out / f"BORROWER_{loan['loan_id']}_{quarter}.xlsx"
    wb.save(path)
    return path


def write_workbooks(loans_csv: Path, quarter: str, out: Path) -> list[Path]:
    out.mkdir(parents=True, exist_ok=True)
    with loans_csv.open(encoding="utf-8") as f:
        return [write_workbook(loan, quarter, out) for loan in csv.DictReader(f)]


def main() -> None:
    """make borrower-files Q=2026Q1 -> data/sim/borrower/<quarter>/BORROWER_<loan>_<quarter>.xlsx"""
    import argparse

    repo = Path(__file__).resolve().parents[4]
    parser = argparse.ArgumentParser(description="Borrower financials workbooks for one quarter")
    parser.add_argument("--quarter", required=True, help="e.g. 2026Q1")
    args = parser.parse_args()
    paths = write_workbooks(
        repo / "data" / "seeds" / "loans_TSR-PCRD.csv",
        args.quarter,
        repo / "data" / "sim" / "borrower" / args.quarter,
    )
    print(f"{args.quarter}: {len(paths)} workbooks in data/sim/borrower/{args.quarter}/")


if __name__ == "__main__":
    main()

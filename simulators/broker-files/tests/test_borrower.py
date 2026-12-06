"""Spec for the borrower financials XLSX simulator (P05 step 6). Written first."""

from decimal import Decimal
from pathlib import Path

from openpyxl import load_workbook

from broker_files.borrower import REQUIRED, write_workbooks

LOANS = Path(__file__).resolve().parents[3] / "data" / "seeds" / "loans_TSR-PCRD.csv"


def _value(ws, label: str):  # type: ignore[no-untyped-def]
    """The value next to a label (labels, not cell positions: how the parser reads it too)."""
    for row in ws.iter_rows(min_col=1, max_col=2):
        if row[0].value == label:
            return row[1].value
    return None


def test_25_workbooks_with_every_required_value(tmp_path: Path) -> None:
    paths = write_workbooks(LOANS, "2026Q1", tmp_path)

    assert len(paths) == 25
    for path in paths:
        wb = load_workbook(path, data_only=True)  # formulas would read back as None here
        for sheet, labels in REQUIRED.items():
            for label in labels:
                assert _value(wb[sheet], label) is not None, (path.name, sheet, label)


def test_title_cells_are_merged_and_numbers_formatted(tmp_path: Path) -> None:
    (path, *_) = write_workbooks(LOANS, "2026Q1", tmp_path)
    ws = load_workbook(path)["Balance Sheet"]

    assert any(str(r).startswith("A1:") for r in ws.merged_cells.ranges)
    debt_cell = next(r[1] for r in ws.iter_rows(min_col=1, max_col=2) if r[0].value == "Total Debt")
    assert debt_cell.number_format == "#,##0"


def test_reported_leverage_agrees_with_the_components(tmp_path: Path) -> None:
    (path, *_) = write_workbooks(LOANS, "2026Q1", tmp_path)
    wb = load_workbook(path, data_only=True)
    debt = Decimal(str(_value(wb["Balance Sheet"], "Total Debt")))
    ebitda = Decimal(str(_value(wb["Income Statement"], "LTM EBITDA")))

    reported = Decimal(str(_value(wb["Compliance"], "Reported Leverage")))

    assert reported == (debt / ebitda).quantize(Decimal("0.01"))


def test_the_same_quarter_is_byte_stable_in_values(tmp_path: Path) -> None:
    a = write_workbooks(LOANS, "2026Q1", tmp_path / "a")[0]
    b = write_workbooks(LOANS, "2026Q1", tmp_path / "b")[0]

    va = [
        c.value for row in load_workbook(a, data_only=True)["Compliance"].iter_rows() for c in row
    ]
    vb = [
        c.value for row in load_workbook(b, data_only=True)["Compliance"].iter_rows() for c in row
    ]
    assert va == vb

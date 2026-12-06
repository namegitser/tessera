"""P05 steps 9 (XLSX half) and 11: borrower workbook -> bronze cells -> recomputed ratios."""

import io
from datetime import UTC, date, datetime
from decimal import Decimal

from openpyxl import Workbook
from pyspark.sql import SparkSession

from extractors.common.landing import checksum
from spark_jobs.conform.borrower_financials import conform_borrower_financials, ratios
from spark_jobs.ingest.load_borrower_bronze import CONTRACT, check_workbook, load_workbook_file
from spark_jobs.ingest.load_bronze import LandedFile

Q_END = date(2026, 3, 31)
VALUES: dict[str, dict[str, float | int]] = {
    "Income Statement": {
        "Revenue": 330_000_000,
        "LTM EBITDA": 55_000_000,
        "LTM Interest Expense": 20_000_000,
    },
    "Balance Sheet": {"Total Debt": 250_000_000, "Cash": 12_000_000},
    "Compliance": {
        "Reported Leverage": 4.55,
        "Maximum Leverage": 5.0,
        "Reported Interest Cover": 2.75,
        "Minimum Interest Cover": 2.0,
    },
}


def workbook(values: dict[str, dict[str, float | int]], borrower: str = "Acme Corp") -> bytes:
    """The simulator's layout: merged title, currency line, label in A and value in B from row 4."""
    wb = Workbook()
    wb.remove(wb.worksheets[0])  # the default empty sheet
    for sheet, rows in values.items():
        ws = wb.create_sheet(sheet)
        ws["A1"] = f"{borrower} - {sheet} (2026Q1)"
        ws.merge_cells("A1:C1")
        ws["A2"] = "Currency: USD"
        for i, (label, value) in enumerate(rows.items(), start=4):
            ws.cell(row=i, column=1, value=label)
            ws.cell(row=i, column=2, value=value).number_format = (
                "0.00" if sheet == "Compliance" else "#,##0"
            )
    out = io.BytesIO()
    wb.save(out)
    return out.getvalue()


def test_domain_doc_ratios_are_exact() -> None:
    r = ratios(Decimal(250_000_000), Decimal(55_000_000), Decimal(20_000_000), Decimal(5))
    assert r.leverage == Decimal("4.5454545455")  # scale 10, half-even
    assert r.headroom_pct == Decimal("0.0909090909")
    assert r.interest_cover == Decimal("2.7500000000")


def test_negative_ebitda_has_no_leverage() -> None:
    r = ratios(Decimal(100), Decimal(-5), Decimal(10), Decimal(5))
    assert (r.leverage, r.headroom_pct) == (None, None)


def test_consistent_workbook_is_valid() -> None:
    checked = check_workbook(workbook(VALUES), CONTRACT)
    assert checked.status == "VALIDATED", checked.error
    assert checked.rows is not None
    cells = {(r[0], r[1]): r for r in checked.rows}
    assert cells[("Balance Sheet", "B4")][4] == "250000000"
    assert cells[("Compliance", "B4")][6] == "0.00"  # number format kept: it gives the precision


def test_missing_required_label_fails_never_zero() -> None:
    broken = {s: dict(v) for s, v in VALUES.items()}
    del broken["Balance Sheet"]["Total Debt"]
    checked = check_workbook(workbook(broken), CONTRACT)
    assert checked.status == "FAILED"
    assert checked.error is not None and "Total Debt" in checked.error


def test_not_a_workbook_is_rejected() -> None:
    assert check_workbook(b"PK not really a zip", CONTRACT).status == "REJECTED_SCHEMA"


def _landed(raw: bytes, loan: str) -> LandedFile:
    return LandedFile(
        f"landing/borrower_financials/2026-03-31/BORROWER_{loan}_2026Q1.xlsx",
        checksum(raw),
        len(raw),
        Q_END,
        datetime(2026, 4, 20, 9, 0, tzinfo=UTC),
    )


def test_recomputed_ratios_flag_a_wrong_compliance_sheet(
    spark: SparkSession, tables: list[str]
) -> None:
    good = workbook(VALUES)
    wrong = workbook(
        {
            s: (v | {"Reported Leverage": 4.2} if s == "Compliance" else v)
            for s, v in VALUES.items()
        },
        borrower="Beta Ltd",
    )
    assert load_workbook_file(spark, good, _landed(good, "LN-0001"), "r1").status == "VALIDATED"
    assert load_workbook_file(spark, wrong, _landed(wrong, "LN-0002"), "r1").status == "VALIDATED"

    assert conform_borrower_financials(spark, Q_END).inserted == 2
    rows = {r.loan_id: r for r in spark.table("tessera.credit.borrower_financials").collect()}
    assert rows["LN-0001"].borrower_id == "Acme Corp"
    assert rows["LN-0001"].leverage == Decimal("4.5454545455")
    assert rows["LN-0001"].headroom_pct == Decimal("0.0909090909")
    assert rows["LN-0001"].calc_mismatch is False
    assert rows["LN-0002"].calc_mismatch is True  # 4.20x reported, 4.55x recomputed
    assert conform_borrower_financials(spark, Q_END).inserted == 0  # re-run: no new versions

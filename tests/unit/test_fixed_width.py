"""Spec for fixed-width parsing and writing (P05 steps 4 and 9; deep dive §3). Written first."""

from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from broker_files.cust_bharat import Holding, statement_lines
from tessera_core.fixed_width import LayoutError, implied_decimal, load_layout, slice_fields

LAYOUT = load_layout(
    Path(__file__).resolve().parents[2] / "contracts/files/cust_bharat_statement.v1.yaml"
)
DAY = date(2026, 3, 16)
GOLDEN = [  # the doc's golden-day file, character for character
    "HCUST-BHARAT 20260316001",
    "DTSRINEQ00001INE000000C01+00000000020000000000000010100000INR20260316",
    "CTSRINEQ00001INR+0000001250000000020260316",
    "T000000002+00000000020000000",
]


def test_the_writer_reproduces_the_golden_file() -> None:
    lines = statement_lines(
        DAY,
        [Holding("TSRINEQ00001", "INE000000C01", Decimal(2000), Decimal(1010), "INR")],
        [("TSRINEQ00001", "INR", Decimal("1250000.00"))],
    )

    assert lines == GOLDEN


def test_a_d_record_is_69_chars_and_round_trips_exactly() -> None:
    d = GOLDEN[1]
    fields = slice_fields(d, LAYOUT.records["D"])

    assert len(d) == 69
    assert implied_decimal(fields["quantity"], 4, signed=True) == Decimal("2000.0000")
    assert implied_decimal(fields["price"], 4, signed=False) == Decimal("1010.0000")
    assert fields["account"] == "TSRINEQ00001" and fields["isin"] == "INE000000C01"


def test_a_short_line_is_a_layout_error() -> None:
    with pytest.raises(LayoutError, match="length 68"):
        slice_fields(GOLDEN[1][:-1], LAYOUT.records["D"])


def test_bad_numbers_are_layout_errors() -> None:
    with pytest.raises(LayoutError):
        implied_decimal("+0000000A020000000", 4, signed=True)
    with pytest.raises(LayoutError):
        implied_decimal("*00000000020000000", 4, signed=True)


def test_negative_quantities_keep_their_sign() -> None:
    assert implied_decimal("-00000000000005000", 4, signed=True) == Decimal("-0.5000")

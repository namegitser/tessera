"""P05 step 7: header drift is classified against the file contract BEFORE anything is parsed."""

from pathlib import Path

import pytest

from spark_jobs.ingest.file_contracts import check_header, load_file_contract

CONTRACT = load_file_contract(
    Path(__file__).resolve().parents[2] / "contracts" / "files" / "pb_alpha_pos.v1.yaml"
)
EXACT = [
    "account_id",
    "as_of_date",
    "id_type",
    "id_value",
    "ticker",
    "quantity",
    "long_short",
    "price",
    "price_ccy",
    "market_value",
]


def test_exact_header_is_none() -> None:
    assert check_header(EXACT, CONTRACT).status == "NONE"


def test_added_column_is_additive() -> None:
    result = check_header([*EXACT, "accrued_interest"], CONTRACT)
    assert result.status == "ADDITIVE"
    assert result.added == ["accrued_interest"]
    assert not result.blocks


def test_renamed_required_column_is_breaking_with_hint() -> None:
    header = ["qty" if h == "quantity" else h for h in EXACT]
    result = check_header(header, CONTRACT)
    assert result.status == "BREAKING"
    assert result.missing == ["quantity"]
    assert result.rename_hints == {"quantity": ["qty"]}
    assert result.blocks


def test_reordered_header_is_recorded_not_blocked() -> None:
    result = check_header(list(reversed(EXACT)), CONTRACT)
    assert result.status == "REORDERED"
    assert not result.blocks


def test_missing_optional_column_is_not_breaking() -> None:
    # ticker is optional: dropping it is drift worth recording, not a reason to block NAV.
    result = check_header([h for h in EXACT if h != "ticker"], CONTRACT)
    assert result.status == "REORDERED"
    assert result.missing == ["ticker"]


@pytest.mark.parametrize("header", [[], ["account_id", "account_id", *EXACT[1:]]])
def test_empty_or_duplicate_header_is_breaking(header: list[str]) -> None:
    assert check_header(header, CONTRACT).status == "BREAKING"

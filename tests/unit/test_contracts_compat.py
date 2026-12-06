"""Contract compatibility rules (P02 step 15): breaking needs a major bump, additive a minor one."""

from typing import Any

from tessera_core.contracts_compat import check_source, check_table, version

TRADES: dict[str, Any] = {
    "table": "tessera.trading.trades",
    "layer": "silver",
    "schema_version": 1,
    "partitioned_by": ["months(trade_date)"],
    "columns": [
        {"name": "trade_id", "type": "string", "nullable": False},
        {"name": "signed_quantity", "type": "decimal(38,10)", "nullable": False},
    ],
}


def _with(**changes: Any) -> dict[str, Any]:
    return TRADES | changes


def _cols(*extra: dict[str, Any], drop: str = "") -> list[dict[str, Any]]:
    return [c for c in TRADES["columns"] if c["name"] != drop] + list(extra)


def test_rename_without_major_bump_fails_with_a_clear_message() -> None:
    renamed = _with(columns=_cols({"name": "qty", "type": "decimal(38,10)", "nullable": False},
                                  drop="signed_quantity"))  # fmt: skip

    problems = check_table("trading.trades", TRADES, renamed)

    assert len(problems) == 1
    assert "column 'signed_quantity' removed or renamed" in problems[0]
    assert "needs 2.0" in problems[0]


def test_rename_with_major_bump_passes() -> None:
    renamed = _with(
        schema_version=2,
        columns=_cols({"name": "qty", "type": "decimal(38,10)"}, drop="signed_quantity"),
    )

    assert check_table("trading.trades", TRADES, renamed) == []


def test_nullable_column_with_minor_bump_passes() -> None:
    added = _with(schema_version="1.1", columns=_cols({"name": "note", "type": "string"}))

    assert check_table("trading.trades", TRADES, added) == []


def test_nullable_column_without_any_bump_fails() -> None:
    added = _with(columns=_cols({"name": "note", "type": "string"}))

    (problem,) = check_table("trading.trades", TRADES, added)
    assert "needs at least 1.1" in problem


def test_type_change_not_null_column_and_partition_change_are_breaking() -> None:
    retyped = [{"name": "trade_id", "type": "int", "nullable": False}, TRADES["columns"][1]]
    for changed in (
        _with(columns=retyped),
        _with(columns=_cols({"name": "must", "type": "string", "nullable": False})),
        _with(partitioned_by=["days(trade_date)"]),
    ):
        (problem,) = check_table("trading.trades", TRADES, changed)
        assert "breaking change without a major version bump" in problem


def test_doc_only_change_needs_no_bump() -> None:
    documented = _with(columns=[c | {"doc": "explained"} for c in TRADES["columns"]])

    assert check_table("trading.trades", TRADES, documented) == []


def test_source_layout_change_needs_a_version_bump() -> None:
    old = {"source": "nse.bhavcopy", "schema_version": 1, "format": "csv_zip", "columns": ["A"]}

    assert check_source("nse", old, old | {"columns": ["A", "B"]})
    assert check_source("nse", old, old | {"columns": ["A", "B"], "schema_version": 2}) == []


def test_version_parsing() -> None:
    assert (version({"schema_version": 1}), version({"schema_version": "2.3"})) == ((1, 0), (2, 3))

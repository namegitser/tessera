"""Specs for the contract validator (P06 step 13; deep dive §10). Written first.

Two halves: `lint_table` (every contract is well-formed: required keys, known types, partition
columns exist) and `check_table` (a change to a contract is classified, and a breaking change needs
a new MAJOR version). Property tests generate random contracts with Hypothesis, so the rules are
checked on thousands of shapes, not only on the examples someone thought of.
"""

import copy
from pathlib import Path
from typing import Any

import yaml
from hypothesis import assume, given
from hypothesis import strategies as st

from tessera_core.contracts_compat import check_table, lint_table

TABLES = Path(__file__).resolve().parents[2] / "contracts" / "tables"
TYPES = ["string", "int", "bigint", "double", "boolean", "date", "timestamp", "decimal(38,10)"]


def _load(name: str) -> dict[str, Any]:
    loaded: dict[str, Any] = yaml.safe_load((TABLES / f"{name}.yaml").read_text(encoding="utf-8"))
    return loaded


def test_every_repo_contract_lints_clean() -> None:
    problems = {p.name: lint_table(yaml.safe_load(p.read_text())) for p in TABLES.glob("*.yaml")}
    assert {k: v for k, v in problems.items() if v} == {}


def test_lint_catches_malformed_contracts() -> None:
    bad = {
        "table": "tessera.x.y",
        "layer": "gold",
        "schema_version": 1,
        "partitioned_by": ["days(missing_col)"],
        "columns": [
            {"name": "a", "type": "strin"},
            {"name": "a", "type": "int"},
            {"name": "b", "type": "string", "allowed": "X"},
        ],
    }
    problems = " | ".join(lint_table(bad))
    assert "unknown type 'strin'" in problems
    assert "duplicate column 'a'" in problems
    assert "partition column 'missing_col'" in problems
    assert "allowed must be a list" in problems
    assert lint_table({"table": "t"}) != []  # missing keys


def test_renaming_nav_per_share_needs_a_major_bump() -> None:
    old = _load("ops_mart.fact_nav_daily")
    new = copy.deepcopy(old)
    for c in new["columns"]:
        if c["name"] == "nav_per_share":
            c["name"] = "nav_ps"
    assert check_table("fact_nav_daily", old, new) != []
    major = int(str(old["schema_version"]).split(".")[0]) + 1
    new["schema_version"] = f"{major}.0"
    assert check_table("fact_nav_daily", old, new) == []


def test_adding_an_allowed_value_is_breaking() -> None:
    """Conservative Tessera rule: consumers with exhaustive matches break on a new enum value."""
    column = {"name": "s", "type": "string", "allowed": ["DRAFT", "SIGNED_OFF"]}
    old = {"table": "t", "layer": "gold", "schema_version": "1.0", "columns": [column]}
    new = copy.deepcopy(old)
    new["columns"][0]["allowed"].append("RESTATED")
    new["schema_version"] = "1.1"
    assert "allowed values added" in " ".join(check_table("t", old, new))
    new["schema_version"] = "2.0"
    assert check_table("t", old, new) == []


# ---------- properties ----------

NAMES = st.from_regex(r"[a-z][a-z_]{0,10}", fullmatch=True)


@st.composite
def contracts(draw: st.DrawFn) -> dict[str, Any]:
    names = draw(st.lists(NAMES, min_size=1, max_size=8, unique=True))
    columns = [
        {"name": n, "type": draw(st.sampled_from(TYPES)), "nullable": draw(st.booleans())}
        for n in names
    ]
    major, minor = draw(st.integers(1, 5)), draw(st.integers(0, 5))
    return {"table": "tessera.x.y", "layer": "gold", "schema_version": f"{major}.{minor}",
            "columns": columns}  # fmt: skip


def _bump(contract: dict[str, Any], major: bool) -> dict[str, Any]:
    new = copy.deepcopy(contract)
    ma, mi = (int(x) for x in contract["schema_version"].split("."))
    new["schema_version"] = f"{ma + 1}.0" if major else f"{ma}.{mi + 1}"
    return new


@given(contracts(), st.data())
def test_removing_any_column_without_a_major_bump_fails(
    old: dict[str, Any], data: st.DataObject
) -> None:
    new = _bump(old, major=False)
    victim = data.draw(st.sampled_from([c["name"] for c in old["columns"]]))
    new["columns"] = [c for c in new["columns"] if c["name"] != victim]
    assert check_table("t", old, new) != []
    assert check_table("t", old, _bump(old, major=True) | {"columns": new["columns"]}) == []


@given(contracts(), NAMES)
def test_adding_a_nullable_column_needs_only_a_minor_bump(old: dict[str, Any], name: str) -> None:
    assume(name not in {c["name"] for c in old["columns"]})
    new = copy.deepcopy(old)
    new["columns"].append({"name": name, "type": "string"})
    assert check_table("t", old, new) != []  # no bump at all: refused
    assert check_table("t", old, _bump(old, major=False) | {"columns": new["columns"]}) == []


@given(contracts(), st.text(max_size=30))
def test_docs_never_need_a_bump(old: dict[str, Any], doc: str) -> None:
    new = copy.deepcopy(old)
    for c in new["columns"]:
        c["doc"] = doc
    assert check_table("t", old, new) == []

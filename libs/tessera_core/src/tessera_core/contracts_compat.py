"""Contract compatibility check for CI (P02 step 15; deep dive §13).

    uv run python -m tessera_core.contracts_compat --base origin/main

Compares every contract under contracts/tables and contracts/sources with its version on the base
branch. A breaking change without a major version bump fails the build, with a message naming the
contract, the change and the version needed. Consumers (jobs, dashboards, Snowflake) read these
tables by column name: a silent rename breaks them all at once.

Table contracts (`schema_version` is MAJOR or MAJOR.MINOR):
- breaking (needs a new MAJOR): a column removed or renamed, a type changed, a nullable column
  made NOT NULL, a NOT NULL column added, the partition spec or layer changed;
- additive (needs a higher version, a minor bump is enough): a nullable column added;
- anything else (docs, comments, sort order, properties) needs no bump.
`allowed` (an enum of values, P06 §10): a value added is breaking (conservative Tessera rule:
consumers with exhaustive matches break); the constraint dropped is breaking; a constraint added or
values removed is additive (a stricter guarantee).
Every table contract is also linted (lint_table): required keys, known types, no duplicate
columns, partition columns that exist, `allowed` as a list.
Source contracts: a change to columns, required columns or format changes how vendor bytes are
read, so it needs a higher schema_version (that is what turns a layout change into a loud failure).
A deleted contract is always an error: deprecate it instead.
"""

import argparse
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

import yaml

KINDS = ("tables", "sources")
REQUIRED = ("table", "layer", "schema_version", "columns")
SIMPLE_TYPES = {"string", "int", "bigint", "double", "boolean", "date", "timestamp", "binary"}
COMPLEX_TYPE = re.compile(r"decimal\(\d+,\d+\)|map<\w+,\w+>|array<\w+>")
# months(price_date) -> price_date; bucket(16, security_id) -> security_id; plain column -> itself
PARTITION = re.compile(r"\w+\((?:\d+,\s*)?(\w+)\)|(\w+)")


def lint_table(contract: dict[str, Any]) -> list[str]:
    """Problems with one table contract on its own (empty list = well-formed)."""
    missing = [k for k in REQUIRED if k not in contract]
    if missing:
        return [f"missing keys {missing}"]
    problems, seen = [], set()
    for c in contract["columns"]:
        name, type_ = c.get("name"), str(c.get("type"))
        if name in seen:
            problems.append(f"duplicate column '{name}'")
        seen.add(name)
        if type_ not in SIMPLE_TYPES and not COMPLEX_TYPE.fullmatch(type_):
            problems.append(f"column '{name}': unknown type '{type_}'")
        if "allowed" in c and not isinstance(c["allowed"], list):
            problems.append(f"column '{name}': allowed must be a list")
    if contract["layer"] != "bronze":  # bronze partitions on its metadata columns (conventions)
        # Re-join first: YAML's flow list splits "bucket(16, security_id)" at its comma, and
        # table_ddl joins the pieces back the same way.
        joined = ", ".join(str(s) for s in contract.get("partitioned_by", []))
        for match in PARTITION.finditer(joined):
            column = match.group(1) or match.group(2)
            if column not in seen:
                problems.append(f"partition column '{column}' unknown")
    try:
        version(contract)
    except ValueError:
        problems.append(f"schema_version {contract['schema_version']!r} is not MAJOR[.MINOR]")
    return problems


def version(contract: dict[str, Any]) -> tuple[int, int]:
    """schema_version as (major, minor): 1 -> (1, 0), "1.2" -> (1, 2)."""
    major, _, minor = str(contract.get("schema_version", "0")).partition(".")
    return int(major), int(minor or 0)


def _columns(contract: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {c["name"]: c for c in contract.get("columns", [])}


def check_table(name: str, old: dict[str, Any], new: dict[str, Any]) -> list[str]:
    """Problems with one table contract change (empty list = compatible)."""
    before, after = _columns(old), _columns(new)
    breaking, additive = [], []
    for col, spec in before.items():
        if col not in after:
            breaking.append(f"column '{col}' removed or renamed")
            continue
        if spec["type"] != after[col]["type"]:
            breaking.append(f"column '{col}' type {spec['type']} -> {after[col]['type']}")
        if spec.get("nullable", True) and not after[col].get("nullable", True):
            breaking.append(f"column '{col}' became NOT NULL")
        breaking_, additive_ = _allowed_change(spec.get("allowed"), after[col].get("allowed"))
        breaking += [f"column '{col}' {msg}" for msg in breaking_]
        additive += [f"column '{col}' {msg}" for msg in additive_]
    for col, spec in after.items():
        if col not in before:
            if spec.get("nullable", True):
                additive.append(f"nullable column '{col}' added")
            else:
                breaking.append(f"NOT NULL column '{col}' added (old rows have no value)")
    for key in ("partitioned_by", "layer", "table"):
        if old.get(key) != new.get(key):
            breaking.append(f"{key} {old.get(key)} -> {new.get(key)}")
    return _verdict(name, old, new, breaking, additive)


def _allowed_change(was: list[Any] | None, now: list[Any] | None) -> tuple[list[str], list[str]]:
    """(breaking, additive) for a column's `allowed` list going from `was` to `now`."""
    if was is None and now is None:
        return [], []
    if now is None:
        return ["allowed values dropped"], []
    if was is None:
        return [], ["allowed values restricted"]
    added, removed = set(now) - set(was), set(was) - set(now)
    if added:
        return [f"allowed values added {sorted(added)}"], []
    return [], (["allowed values restricted"] if removed else [])


def check_source(name: str, old: dict[str, Any], new: dict[str, Any]) -> list[str]:
    """Problems with one source contract change."""
    changed = [k for k in ("columns", "required", "format") if old.get(k) != new.get(k)]
    if changed and version(new) <= version(old):
        return [
            f"{name}: {', '.join(changed)} changed but schema_version stayed {version(old)[0]}: "
            "bump it (a changed vendor layout must be a new contract version)"
        ]
    return []


def _verdict(
    name: str, old: dict[str, Any], new: dict[str, Any], breaking: list[str], additive: list[str]
) -> list[str]:
    was, now = version(old), version(new)
    if breaking and now[0] <= was[0]:
        return [
            f"{name}: breaking change without a major version bump "
            f"({was[0]}.{was[1]} -> {now[0]}.{now[1]}; needs {was[0] + 1}.0): {'; '.join(breaking)}"
        ]
    if additive and now <= was:
        return [
            f"{name}: {'; '.join(additive)} without a version bump "
            f"(needs at least {was[0]}.{was[1] + 1})"
        ]
    return []


def _git(*args: str) -> subprocess.CompletedProcess[str]:
    """Run git with a fixed argument list (no shell); the ref comes from CI or the developer."""
    return subprocess.run(["git", *args], capture_output=True, text=True, check=False)  # noqa: S603, S607


def _at_base(base: str, path: str) -> dict[str, Any] | None:
    """The contract as it is on the base branch, or None if it is new."""
    shown = _git("show", f"{base}:{path}")
    if shown.returncode != 0:
        return None
    loaded: dict[str, Any] = yaml.safe_load(shown.stdout)
    return loaded


def _base_paths(base: str, kind: str) -> list[str]:
    listed = _git("ls-tree", "--name-only", f"{base}:contracts/{kind}")
    return [f"contracts/{kind}/{n}" for n in listed.stdout.split() if n.endswith(".yaml")]


def check_repo(repo: Path, base: str) -> list[str]:
    problems = []
    for kind in KINDS:
        for path in _base_paths(base, kind):
            if not (repo / path).exists():
                problems.append(f"{path}: contract deleted (deprecate it instead)")
        for file in sorted((repo / "contracts" / kind).glob("*.yaml")):
            rel = str(file.relative_to(repo))
            new: dict[str, Any] = yaml.safe_load(file.read_text(encoding="utf-8"))
            if kind == "tables":
                problems += [f"{rel}: {p}" for p in lint_table(new)]
            old = _at_base(base, rel)
            if old is None:
                continue  # a new contract: nothing to be compatible with
            check = check_table if kind == "tables" else check_source
            problems += check(rel, old, new)
    return problems


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base", default="origin/main", help="git ref to compare with")
    args = parser.parse_args()
    problems = check_repo(Path.cwd(), args.base)
    for problem in problems:
        print(f"::error::{problem}")  # GitHub Actions shows these as annotations
    if problems:
        sys.exit(1)
    print(f"contracts compatible with {args.base}")


if __name__ == "__main__":
    main()

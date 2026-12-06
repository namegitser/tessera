"""File contracts (contracts/files/*.yaml) and header drift detection (P05 deep dive §6).

Why an explicit check: Spark's CSV reader with a supplied schema and header=true maps columns BY
POSITION (enforceSchema=true) and ignores the header names, so a renamed or reordered column
silently shifts values into the wrong fields. The header is compared with the contract first:

    BREAKING  a required column is missing (renamed or dropped), or the header is empty/duplicated
              -> manifest REJECTED_SCHEMA, file not parsed, SEV2 incident with a rename hint
    ADDITIVE  unknown extra column(s) -> parse known columns by name, SEV3 warning
    REORDERED same known columns in another order, or an optional one missing -> parse by name
    NONE      exactly the contract's header
"""

import difflib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml


@dataclass(frozen=True)
class FileColumn:
    name: str
    type: str  # string, date, decimal (parsed in silver; bronze keeps text)
    required: bool


@dataclass(frozen=True)
class FileContract:
    file: str  # e.g. pb_alpha_pos
    version: int
    file_kind: str  # POS, CASH, TXN, STATEMENT
    columns: tuple[FileColumn, ...]

    @property
    def names(self) -> list[str]:
        return [c.name for c in self.columns]


@dataclass(frozen=True)
class DriftResult:
    status: str  # NONE, REORDERED, ADDITIVE, BREAKING
    missing: list[str] = field(default_factory=list)
    added: list[str] = field(default_factory=list)
    rename_hints: dict[str, list[str]] = field(default_factory=dict)

    @property
    def blocks(self) -> bool:
        return self.status == "BREAKING"


def load_file_contract(path: Path) -> FileContract:
    raw: dict[str, Any] = yaml.safe_load(path.read_text(encoding="utf-8"))
    return FileContract(
        raw["file"],
        int(raw["version"]),
        raw["file_kind"],
        tuple(FileColumn(c["name"], c["type"], bool(c["required"])) for c in raw["columns"]),
    )


def check_header(header: list[str], contract: FileContract) -> DriftResult:
    """Classify the header line against the contract (the most severe finding wins)."""
    expected = contract.names
    if not header or len(set(header)) != len(header):
        return DriftResult("BREAKING", missing=[c for c in expected if c not in header])
    missing_required = [c.name for c in contract.columns if c.required and c.name not in header]
    missing = [c for c in expected if c not in header]
    added = [h for h in header if h not in expected]
    if missing_required:
        hints = {m: _rename_hint(m, added) for m in missing_required}
        return DriftResult("BREAKING", missing=missing, added=added, rename_hints=hints)
    if added:
        return DriftResult("ADDITIVE", missing=missing, added=added)
    if header != expected:
        return DriftResult("REORDERED", missing=missing)
    return DriftResult("NONE")


def _rename_hint(missing: str, added: list[str]) -> list[str]:
    """The added column that most likely IS the missing one: a close spelling (difflib ratio >=
    0.6, e.g. quantitiy), else an abbreviation (same first letter, letters in order: qty)."""
    close = difflib.get_close_matches(missing, added, n=1, cutoff=0.6)
    if close:
        return close
    return [a for a in added if a[:1] == missing[:1] and _is_subsequence(a, missing)][:1]


def _is_subsequence(short: str, long: str) -> bool:
    letters = iter(long)
    return all(ch in letters for ch in short)  # `in` consumes the iterator up to the match

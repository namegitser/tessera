"""Paths shared by the pipeline specs (a plain module: conftest.py cannot be imported directly)."""

from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SOURCES = REPO / "contracts" / "sources"
TABLES = REPO / "contracts" / "tables"
FIXTURES = Path(__file__).parent / "fixtures"

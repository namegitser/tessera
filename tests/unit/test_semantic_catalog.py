"""Step 13: every column of every allow-listed view is described; money says its currency basis."""

from pathlib import Path

import yaml

from tessera_core import semantic


def test_catalog_covers_every_column_and_currency_basis() -> None:
    catalog = semantic.load()
    assert semantic.problems(catalog) == []
    assert len(catalog) == 8
    mv = {c["name"]: c for c in catalog["agent_views.positions_daily"]["columns"]}
    assert mv["market_value_local"]["currency_basis"] == "local"
    assert mv["market_value_base"]["currency_basis"] == "base"


def test_a_missing_column_is_reported(tmp_path: Path) -> None:
    entry = yaml.safe_load((semantic.SEMANTIC / "nav_daily.yaml").read_text())
    del entry["columns"]["nav"]
    entry["columns"]["shares_outstanding"].pop("unit")
    (tmp_path / "nav_daily.yaml").write_text(yaml.safe_dump(entry))
    found = semantic.problems(semantic.load(tmp_path))
    assert "agent_views.nav_daily.nav: no catalog entry" in found
    assert "agent_views.nav_daily.shares_outstanding: decimal column without a unit" in found

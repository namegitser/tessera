"""The semantic catalog (blueprint §5.4; P11 deep dive §4, step 13).

analytics/semantic/<view>.yaml says what each allow-listed view MEANS: grain, caveats, synonyms,
example questions, and per column its meaning, unit and (for money) currency basis, e.g. that
market_value_local is in rupees for India equity while market_value_base is USD. Types come
from the contracts, so the catalog cannot drift from the schemas: `problems()` lists every
contract column without an entry and every money column without a currency basis.
"""

from pathlib import Path
from typing import Any

import yaml

REPO = Path(__file__).resolve().parents[4]
SEMANTIC = REPO / "analytics" / "semantic"
CONTRACTS = REPO / "contracts" / "tables"
UNITS = {
    "money",
    "quantity",
    "shares",
    "rate",
    "percent",
    "probability",
    "ratio",
    "basis_points",
    "fx_rate",
    "years",
}


def load(
    semantic_dir: Path = SEMANTIC, contracts_dir: Path = CONTRACTS
) -> dict[str, dict[str, Any]]:
    """view name -> entry, with each column's contract type merged in."""
    out = {}
    for f in sorted(semantic_dir.glob("*.yaml")):
        entry = yaml.safe_load(f.read_text())
        contract = yaml.safe_load((contracts_dir / f"{entry['base_table']}.yaml").read_text())
        cols = entry.get("columns") or {}
        entry["columns"] = [
            {"name": c["name"], "type": c["type"]} | cols.get(c["name"], {})
            for c in contract["columns"]
        ]
        entry["_described"] = set(cols)
        out[entry["view"]] = entry
    return out


def problems(catalog: dict[str, dict[str, Any]]) -> list[str]:
    found = []
    for view, entry in catalog.items():
        for c in entry["columns"]:
            where = f"{view}.{c['name']}"
            if c["name"] not in entry["_described"]:
                found.append(f"{where}: no catalog entry")
            elif c["type"].startswith("decimal") and c.get("unit") not in UNITS:
                found.append(f"{where}: decimal column without a unit")
            elif c.get("unit") == "money" and c.get("currency_basis") not in ("base", "local"):
                found.append(f"{where}: money column without currency_basis base|local")
        for extra in entry["_described"] - {c["name"] for c in entry["columns"]}:
            found.append(f"{view}.{extra}: described but not in the contract")
    return found


def public(catalog: dict[str, dict[str, Any]], views: set[str] | None = None) -> dict[str, Any]:
    """The JSON served as tessera://catalog (internal bookkeeping removed)."""
    return {
        v: {k: x for k, x in e.items() if not k.startswith("_")}
        for v, e in catalog.items()
        if views is None or v in views
    }

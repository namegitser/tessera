"""Spec for the PB-ALPHA file writer and its fault injectors (P05 step 4). Written first."""

import hashlib
import json
from datetime import date
from decimal import Decimal
from pathlib import Path

from broker_files.pb_alpha import (
    PbPosition,
    apply_position_faults,
    apply_schema_drift,
    drift_kind,
    positions_csv,
    write_delivery,
)
from tessera_faults import Drawer, load_config

CONFIG = Path(__file__).resolve().parents[3] / "config" / "sim" / "faults.yaml"
DAY = date(2026, 3, 16)
D = Decimal
GOLDEN = [
    PbPosition("PBA-TSR-USLS", "A", "STOCKA001", "STKA", D(1000), D("115.00"), "USD"),
    PbPosition("PBA-TSR-USLS", "B", "STOCKB001", "STKB", D(-500), D("23.50"), "USD"),
]


def test_positions_csv_matches_the_golden_layout() -> None:
    assert positions_csv(DAY, GOLDEN).splitlines() == [
        "account_id,as_of_date,id_type,id_value,ticker,quantity,long_short,price,price_ccy,market_value",
        "PBA-TSR-USLS,2026-03-16,CUSIP,STOCKA001,STKA,1000,L,115.00,USD,115000.00",
        "PBA-TSR-USLS,2026-03-16,CUSIP,STOCKB001,STKB,500,S,23.50,USD,-11750.00",
    ]


def _many() -> list[PbPosition]:
    return [
        PbPosition(
            "PBA-TSR-USLS", f"S{i:04d}", f"CUSIP{i:04d}", f"T{i}", D(1000), D("50.00"), "USD"
        )
        for i in range(3000)
    ]


def test_at_most_one_fault_per_position_and_deterministic() -> None:
    drawer = Drawer(load_config(CONFIG), DAY, "pb_alpha")

    rows, faults = apply_position_faults(_many(), drawer)
    rows2, faults2 = apply_position_faults(list(reversed(_many())), drawer)

    keys = [f.target_key for f in faults]
    assert len(keys) == len(set(keys))  # one fault per (account, security)
    assert sorted(f.target_key for f in faults) == sorted(
        f.target_key for f in faults2
    )  # order-free
    assert {f.fault_type for f in faults} <= {
        "PB_MISSING_POSITION",
        "PB_QTY_MISMATCH",
        "PB_PRICE_MISMATCH",
    }
    missing = {f.target_key for f in faults if f.fault_type == "PB_MISSING_POSITION"}
    assert len(rows) == 3000 - len(missing)


def test_a_price_fault_stays_on_the_cent_grid_and_logs_both_values() -> None:
    drawer = Drawer(load_config(CONFIG), DAY, "pb_alpha")

    rows, faults = apply_position_faults(_many(), drawer)

    price = next(f for f in faults if f.fault_type == "PB_PRICE_MISMATCH")
    row = next(r for r in rows if f"{r.account_id}|{r.security_id}" == price.target_key)
    assert row.price == D(price.injected) and row.price == row.price.quantize(D("0.01"))
    assert price.original == "50.00" and price.injected != "50.00"


def test_the_marker_lists_every_file_with_its_checksum(tmp_path: Path) -> None:
    files = write_delivery(
        tmp_path,
        DAY,
        GOLDEN,
        cash_rows=[("PBA-TSR-USLS", "BAL", "USD", D("1000000.00"), DAY, "CLOSING", "")],
        txn_rows=[],
    )

    marker = json.loads((tmp_path / "PB_ALPHA_20260316.done").read_text())
    assert [f["name"] for f in marker["files"]] == [p.name for p in files]
    for entry, path in zip(marker["files"], files, strict=True):
        assert entry["sha256"] == hashlib.sha256(path.read_bytes()).hexdigest()
    assert marker["files"][0]["rows"] == 2 and marker["counterparty"] == "PB-ALPHA"


def test_schema_drift_happens_on_exactly_one_weekday_per_month() -> None:
    cfg = load_config(CONFIG)
    for month in (3, 4, 5):
        days = [date(2026, month, d) for d in range(1, 32) if _valid(2026, month, d)]
        drifted = [(d, drift_kind(cfg, d, "pb_alpha")) for d in days]
        hits = [(d, k) for d, k in drifted if k is not None]
        assert len(hits) == 1, hits
        assert hits[0][0].weekday() < 5
        assert hits[0][1] in ("ADD_COLUMN", "RENAME_COLUMN")


def _valid(y: int, m: int, d: int) -> bool:
    try:
        date(y, m, d)
    except ValueError:
        return False
    return True


def test_drifted_headers() -> None:
    text = positions_csv(DAY, GOLDEN)
    renamed = apply_schema_drift(text, "RENAME_COLUMN").splitlines()
    added = apply_schema_drift(text, "ADD_COLUMN").splitlines()
    assert renamed[0].split(",")[5] == "qty" and renamed[1:] == text.splitlines()[1:]
    assert added[0].endswith(",accrued_interest") and added[1].endswith(",0.00")


def test_the_marker_matches_a_drifted_file(tmp_path: Path) -> None:
    paths = write_delivery(tmp_path, DAY, GOLDEN, [], [], pos_drift="RENAME_COLUMN")
    marker = json.loads((tmp_path / "PB_ALPHA_20260316.done").read_text())
    pos = next(p for p in paths if "POS" in p.name)
    assert "qty" in pos.read_text().splitlines()[0]
    assert marker["files"][0]["sha256"] == hashlib.sha256(pos.read_bytes()).hexdigest()

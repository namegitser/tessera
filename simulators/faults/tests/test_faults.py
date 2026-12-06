"""Spec for tessera_faults (P05 step 2). Written first."""

import os
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from tessera_faults import Drawer, FaultLog, load_config

CONFIG = Path(__file__).resolve().parents[3] / "config" / "sim" / "faults.yaml"
DAY = date(2026, 3, 16)
KEYS = [f"PBA-TSR-USLS|SEC{i:04d}" for i in range(4000)]


def _selected(drawer: Drawer, fault: str) -> set[str]:
    return {k for k in KEYS if drawer.fires(fault, k)}


def test_same_seed_and_date_give_identical_draws() -> None:
    cfg = load_config(CONFIG)

    first = _selected(Drawer(cfg, DAY, "pb_alpha"), "PB_QTY_MISMATCH")
    again = _selected(Drawer(cfg, DAY, "pb_alpha"), "PB_QTY_MISMATCH")
    other_day = _selected(Drawer(cfg, date(2026, 3, 17), "pb_alpha"), "PB_QTY_MISMATCH")

    assert first == again and first != other_day
    assert 5 <= len(first) <= 40  # rate 0.5% of 4,000 = 20 expected


def test_changing_the_price_rate_does_not_move_quantity_faults() -> None:
    cfg = load_config(CONFIG)
    louder = load_config(CONFIG)
    louder.faults["PB_PRICE_MISMATCH"]["rate"] = "0.5"

    base = _selected(Drawer(cfg, DAY, "pb_alpha"), "PB_QTY_MISMATCH")
    after = _selected(Drawer(louder, DAY, "pb_alpha"), "PB_QTY_MISMATCH")

    assert base == after  # independent streams
    assert len(_selected(Drawer(louder, DAY, "pb_alpha"), "PB_PRICE_MISMATCH")) > 1000


def test_magnitudes_are_decimal_and_within_range() -> None:
    drawer = Drawer(load_config(CONFIG), DAY, "pb_alpha")

    pct = drawer.magnitude_pct("PB_PRICE_MISMATCH", KEYS[0])
    shares = drawer.magnitude_shares("PB_QTY_MISMATCH", KEYS[0])

    assert isinstance(pct, Decimal) and Decimal("0.00005") <= pct <= Decimal("0.02")
    assert 1 <= shares <= 100 and drawer.sign("PB_QTY_MISMATCH", KEYS[0]) in (-1, 1)


def test_a_disabled_fault_never_fires() -> None:
    cfg = load_config(CONFIG)
    cfg.faults["PB_MISSING_POSITION"]["enabled"] = False

    assert _selected(Drawer(cfg, DAY, "pb_alpha"), "PB_MISSING_POSITION") == set()


SIM_DSN = os.environ.get("TESSERA_SIM_DSN")


@pytest.mark.skipif(not SIM_DSN, reason="set TESSERA_SIM_DSN to run against the sim database")
def test_logging_the_same_fault_twice_inserts_one_row() -> None:
    log = FaultLog(SIM_DSN or "", seed=99999)  # a seed no simulator uses: test rows stay apart
    args = dict(
        business_date=DAY,
        fault_type="PB_QTY_MISMATCH",
        simulator="test",
        target_key="PBA|TEST",
        original="1000",
        injected="1005",
        details={"t": 1},
    )

    first = log.record(**args)  # type: ignore[arg-type]
    second = log.record(**args)  # type: ignore[arg-type]

    assert (first, second) == (True, False)
    log.delete_seed_rows()  # leave the shared table as it was


def test_share_is_deterministic_and_respects_its_probability() -> None:
    cfg = load_config(CONFIG)
    drawer = Drawer(cfg, date(2026, 3, 16), "pb_alpha")
    late = [drawer.share("FILE_MISSING_OR_LATE", f"k{i}", "late_share") for i in range(2000)]
    assert late == [
        drawer.share("FILE_MISSING_OR_LATE", f"k{i}", "late_share") for i in range(2000)
    ]
    assert 0.45 < sum(late) / len(late) < 0.55  # late_share "0.5"

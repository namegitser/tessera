"""Deterministic fault injection and the hidden fault log (blueprint §3.6; P05 deep dive §1).

    cfg = load_config(Path("config/sim/faults.yaml"))
    drawer = Drawer(cfg, date(2026, 3, 16), "pb_alpha")
    if drawer.fires("PB_QTY_MISMATCH", "PBA-TSR-USLS|<security>"): ...
    FaultLog(dsn, cfg.seed).record(...)

Every draw is a function of (seed, business date, simulator, fault type, purpose, key) only, through
its own SHA-256-seeded generator. So the same date always gives the same faults; changing one
fault's rate never moves another; and a position's fate does not depend on row order or on which
other positions exist (stronger than one stream per fault drawn in sorted key order).
"""

import hashlib
import json
import random
import uuid
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml

# Name-based fault ids (uuid5) live in their own namespace, distinct from the trade generator's.
NAMESPACE = uuid.UUID("8f2b6d4e-1c3a-5b7f-9e0d-2a4c6e8f0b13")


@dataclass
class FaultConfig:
    version: str
    seed: int
    faults: dict[str, dict[str, Any]] = field(default_factory=dict)


def load_config(path: Path) -> FaultConfig:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    return FaultConfig(str(raw["version"]), int(raw["seed"]), dict(raw["faults"]))


class Drawer:
    """All fault draws of one simulator for one business date."""

    def __init__(self, cfg: FaultConfig, business_date: date, simulator: str) -> None:
        self.cfg, self.date, self.simulator = cfg, business_date, simulator

    def _rng(self, fault_type: str, key: str, purpose: str) -> random.Random:
        text = (
            f"{self.cfg.seed}|{self.date.isoformat()}|{self.simulator}|{fault_type}|{purpose}|{key}"
        )
        seed = int.from_bytes(hashlib.sha256(text.encode()).digest()[:8], "big")
        return random.Random(seed)  # noqa: S311 (simulation sampling, not cryptography)

    def fires(self, fault_type: str, key: str) -> bool:
        spec = self.cfg.faults.get(fault_type, {})
        if not spec.get("enabled", False) or "rate" not in spec:
            return False
        # The uniform draw is a float in [0, 1): a sampling probability, not money.
        return self._rng(fault_type, key, "fire").random() < float(Decimal(str(spec["rate"])))

    def sign(self, fault_type: str, key: str) -> int:
        return 1 if self._rng(fault_type, key, "sign").random() < 0.5 else -1

    def magnitude_shares(self, fault_type: str, key: str) -> int:
        m = self.cfg.faults[fault_type]["magnitude"]
        return self._rng(fault_type, key, "shares").randint(
            int(m["shares_min"]), int(m["shares_max"])
        )

    def magnitude_pct(self, fault_type: str, key: str) -> Decimal:
        """A fraction in [pct_min, pct_max] from an integer draw, so it is an exact Decimal."""
        m = self.cfg.faults[fault_type]["magnitude"]
        lo, hi = Decimal(str(m["pct_min"])), Decimal(str(m["pct_max"]))
        step = Decimal("0.00001")
        n = self._rng(fault_type, key, "pct").randint(0, int((hi - lo) / step))
        return lo + step * n

    def share(self, fault_type: str, key: str, field: str) -> bool:
        """An independent second draw that is True with probability spec[field] (late_share)."""
        p = float(Decimal(str(self.cfg.faults[fault_type][field])))  # a probability, not money
        return self._rng(fault_type, key, field).random() < p

    def choice(self, fault_type: str, key: str, options: list[Any]) -> Any:
        return self._rng(fault_type, key, "choice").choice(options)


class FaultLog:
    """Writes to sim.fault_log as the `sim` owner (never a platform role). Idempotent per fault."""

    def __init__(self, dsn: str, seed: int) -> None:
        self.dsn, self.seed = dsn, seed

    def fault_id(
        self, business_date: date, simulator: str, fault_type: str, target_key: str
    ) -> uuid.UUID:
        return uuid.uuid5(
            NAMESPACE, f"{self.seed}|{business_date}|{simulator}|{fault_type}|{target_key}"
        )

    def record(
        self,
        business_date: date,
        fault_type: str,
        simulator: str,
        target_key: str,
        original: str | None,
        injected: str | None,
        details: dict[str, Any],
        run_id: str = "",
    ) -> bool:
        """True if the row is new, False if this fault was already logged (a re-run)."""
        import psycopg

        fid = self.fault_id(business_date, simulator, fault_type, target_key)
        with psycopg.connect(self.dsn) as conn:
            cur = conn.execute(
                """INSERT INTO sim.fault_log (fault_id, run_id, business_date, fault_type,
                                              source, simulator, target_key, original_value,
                                              injected_value, details)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                   ON CONFLICT (fault_id) DO NOTHING""",
                (
                    fid,
                    run_id,
                    business_date,
                    fault_type,
                    simulator,
                    simulator,
                    target_key,
                    original,
                    injected,
                    json.dumps(details | {"seed": self.seed}, sort_keys=True),
                ),
            )
            return cur.rowcount == 1

    def delete_seed_rows(self) -> None:
        """Tests only: remove the rows this seed wrote."""
        import psycopg

        with psycopg.connect(self.dsn) as conn:
            conn.execute("DELETE FROM sim.fault_log WHERE details->>'seed' = %s", (str(self.seed),))

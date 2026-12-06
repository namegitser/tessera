"""Replay parity: online features == offline features for one day (P09 step 12; deep dive §7).

    make feast-parity DATE=2026-03-17

Runs in Feast's environment. For every entity exported for DATE, reads the online value through
Feast and compares it with the offline Parquet row. Any difference (a wrong TTL, a stale
materialisation, a type change in the export) is a mismatch; the exit code is 1 if the rate > 0.
"""

import math
import sys
from pathlib import Path

import pyarrow.parquet as pq
from feast import FeatureStore

REPO = Path(__file__).resolve().parent
OFFLINE = REPO.parents[2] / "data" / "feast" / "offline"
VIEWS = {
    "price_anomaly_features": ("price_stats", "security_id"),
    "break_features": ("break_stats", "break_id"),
}


def same(a: object, b: object) -> bool:
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, float) or isinstance(b, float):
        return math.isclose(float(a), float(b), rel_tol=1e-9, abs_tol=1e-12)  # type: ignore[arg-type]
    return a == b


def main(day: str) -> int:
    fs = FeatureStore(repo_path=str(REPO))
    checked = mismatched = 0
    for table, (view, key) in VIEWS.items():
        rows = pq.read_table(OFFLINE / table / f"as_of_date={day}.parquet").to_pylist()
        names = [f.name for f in fs.get_feature_view(view).features]
        online = fs.get_online_features(
            features=[f"{view}:{n}" for n in names], entity_rows=[{key: r[key]} for r in rows]
        ).to_dict()
        for i, r in enumerate(rows):
            for n in names:
                checked += 1
                if not same(r.get(n), online[n][i]):
                    mismatched += 1
                    if mismatched <= 5:
                        print(
                            f"mismatch {view}.{n} {r[key]}: "
                            f"offline={r.get(n)!r} online={online[n][i]!r}"
                        )
    rate = mismatched / max(1, checked)
    print(f"{day}: {checked} values checked, {mismatched} mismatched ({rate:.1%})")
    return 1 if mismatched else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))

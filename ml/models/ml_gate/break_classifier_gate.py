"""CI model gate for the break classifier (P08 step 17; deep dive §10; blueprint §13.1).

    make ml-gate        # exit 1 = this change makes the classifier worse

Retrains with the current code on a fixed, generated fixture whose classes follow the simulator's
fingerprints, and compares with champion_metrics.json (recorded from the champion's run) using
the promotion rule in its CI form: macro-F1 within 0.5 pts and no class recall down by more than
2 pts. Dropping a feature such as qty_ratio costs MISSED_CORP_ACTION recall and fails the gate.
Improving the model means re-recording the json in the same PR, where a reviewer sees it.
No MLflow, no lakehouse: CI has neither.
"""

import json
import sys
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import numpy as np

from tessera_models.break_classifier.train import (
    fit_xgboost,
    matrix,
    predict_xgboost,
)
from tessera_models.common.gate import GateMetrics, Verdict, gate
from tessera_models.common.metrics import macro_f1, per_class_recall

CHAMPION = Path(__file__).with_name("champion_metrics.json")
SEED = 7

CLASSES = ["TIMING", "PRICE_SOURCE", "MISSED_CORP_ACTION", "BOOKING_ERROR"]


def synthetic_rows(n: int, seed: int) -> list[dict[str, Any]]:
    """Rows whose class follows the simulator's fingerprints (deep dive §4), with noise."""
    rng = np.random.default_rng(seed)
    rows = []
    for i in range(n):
        label = CLASSES[int(rng.choice(4, p=[0.55, 0.2, 0.1, 0.15]))]
        row: dict[str, Any] = {
            "break_id": f"b{i}",
            "as_of_date": date(2026, 1, 1) + timedelta(days=i % 120),
            "log_abs_amount": float(rng.uniform(5, 14)),
            "amount_sign": int(rng.choice([-1, 1])),
            "days_since_trade": int(rng.integers(0, 10)),
            "qty_ratio": float(rng.uniform(0.7, 1.3)),
            "frac_mv_from_qty": float(rng.uniform(0, 1)),
            "price_diff_bp": float(rng.normal(0, 3)),
            "sec_break_rate_60d": float(rng.uniform(0, 0.1)),
            "ca_within_3d": bool(rng.random() < 0.1),
            "unsettled_qty_match": False,
            "existed_yesterday": bool(rng.random() < 0.3),
            "break_kind": "QUANTITY",
            "security_type": "EQUITY",
            "counterparty_id": "PB-ALPHA",
            "label": label,
        }
        if label == "TIMING":
            row |= {"unsettled_qty_match": bool(rng.random() < 0.9), "days_since_trade": 0}
        elif label == "PRICE_SOURCE":
            row |= {
                "break_kind": "PRICE",
                "price_diff_bp": float(rng.normal(80, 30)),
                "qty_ratio": 1.0,
            }
        elif label == "MISSED_CORP_ACTION":
            row |= {
                "qty_ratio": float(rng.choice([2.0, 0.5, 3.0])),
                "ca_within_3d": True,
                "frac_mv_from_qty": 1.0,
            }
        else:
            row |= {
                "break_kind": str(rng.choice(["QUANTITY", "ONE_SIDED"])),
                "frac_mv_from_qty": 1.0,
            }
        rows.append(row)
    return rows


def candidate_metrics() -> GateMetrics:
    rows = synthetic_rows(1200, seed=SEED)
    x, y = matrix(rows, CLASSES)
    model = fit_xgboost(x[:800], y[:800], x[800:950], y[800:950], len(CLASSES), seed=SEED)
    pred = predict_xgboost(model, x[950:]).argmax(axis=1)
    recall = per_class_recall(y[950:], pred, len(CLASSES))
    return GateMetrics(
        macro_f1=round(macro_f1(y[950:], pred, len(CLASSES)), 4),
        recall={c: round(r, 4) for c, r in zip(CLASSES, recall, strict=True) if not np.isnan(r)},
    )


def run_gate() -> tuple[Verdict, GateMetrics]:
    recorded = json.loads(CHAMPION.read_text())
    champion = GateMetrics(macro_f1=recorded["macro_f1"], recall=recorded["recall"])
    candidate = candidate_metrics()
    return gate(candidate, champion, require_gain=False), candidate


def main() -> None:  # pragma: no cover
    if "--record" in sys.argv:  # a reviewed model improvement re-records the champion
        m = candidate_metrics()
        CHAMPION.write_text(
            json.dumps({"macro_f1": m.macro_f1, "recall": m.recall}, indent=2) + "\n"
        )
        print(f"recorded {CHAMPION.name}: {m}")
        return
    verdict, m = run_gate()
    print(("PASS: " if verdict.passed else "FAIL: ") + verdict.reason, m)
    sys.exit(0 if verdict.passed else 1)


if __name__ == "__main__":
    main()

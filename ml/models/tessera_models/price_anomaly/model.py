"""One day's price-quality verdicts: rules first, then the Isolation Forest rank (P08 deep dive §6).

quality_flag = STALE or SUSPECT if a rule fires; else SUSPECT if the IF rank <= 20; else OK. Score
and rule hits are kept for every row so a reviewer sees why. The queue holds 20 a day, so on a
normal day precision@20 is bounded by ~0.735 / 20 faults (the base rate, §6).
"""

from dataclasses import dataclass
from typing import Any

import numpy as np
from sklearn.ensemble import IsolationForest

from tessera_features.encode import encode
from tessera_features.price_features import FEATURE_SET_VERSION
from tessera_models.price_anomaly.iforest import fit_score
from tessera_models.price_anomaly.rules import rule_hits

QUEUE_SIZE = 20


@dataclass(frozen=True)
class Verdict:
    security_id: str
    quality_flag: str  # OK, STALE, SUSPECT
    rule_hits: list[str]
    anomaly_score: float
    anomaly_rank: int  # 1 = most anomalous


def score_day(
    rows: list[dict[str, Any]], seed: int, model: IsolationForest | None = None
) -> list[Verdict]:
    """`rows`: price_anomaly_features for one as_of_date. With the registered reference `model` the
    day is judged against history; without one, the forest is fit on the day's own universe."""
    if not rows:
        return []
    x = np.array([encode(r, FEATURE_SET_VERSION) for r in rows], dtype=np.float64)
    if model is not None:
        scores = -model.score_samples(np.nan_to_num(x))
    elif len(rows) > 2:
        scores = fit_score(x, seed=seed)
    else:
        scores = np.full(len(rows), 0.5)
    ranks = np.empty(len(rows), dtype=int)
    ranks[np.argsort(-scores, kind="stable")] = np.arange(1, len(rows) + 1)
    out = []
    for r, s, rank in zip(rows, scores, ranks, strict=True):
        sector_median = None if r["ret_vs_sector"] is None else r["ret_1d"] - r["ret_vs_sector"]
        hits = rule_hits(r | {"sector_moved": bool(sector_median)})
        flag = "STALE" if "STALE" in hits else "SUSPECT" if hits or rank <= QUEUE_SIZE else "OK"
        out.append(Verdict(r["security_id"], flag, hits, float(s), int(rank)))
    return out


def recall_at_queue(verdicts: list[Verdict], faulty: set[str]) -> float | None:
    """Share of injected faults that reached the queue (a rule fired or rank <= 20)."""
    if not faulty:
        return None
    flagged = {v.security_id for v in verdicts if v.rule_hits or v.anomaly_rank <= QUEUE_SIZE}
    return len(flagged & faulty) / len(faulty)


def precision_at_queue(verdicts: list[Verdict], faulty: set[str]) -> float:
    top = {v.security_id for v in verdicts if v.anomaly_rank <= QUEUE_SIZE}
    return len(top & faulty) / max(1, len(top))


def if_only_catches(verdicts: list[Verdict], faulty: set[str]) -> int:
    """Faults the forest queued that no rule caught: the forest's incremental value (§6)."""
    return sum(
        1
        for v in verdicts
        if v.security_id in faulty and not v.rule_hits and v.anomaly_rank <= QUEUE_SIZE
    )


def log_price_serving(model: IsolationForest, x: np.ndarray) -> None:
    """ONNX artefacts for the reference forest (P09 step 2), parity-checked like the classifier.
    The served output is the anomaly score s (higher = more anomalous)."""
    from tessera_features.encode import feature_names
    from tessera_models.common.export_onnx import (
        ML_OPSET,
        OPSET,
        export_sklearn,
        log_serving_artefacts,
        onnx_iforest_scores,
    )

    xf = np.nan_to_num(x).astype(np.float32)
    onnx_bytes = export_sklearn(model, xf.shape[1])
    scores = onnx_iforest_scores(onnx_bytes, xf)
    if np.abs(scores - (-model.score_samples(xf))).max() > 1e-6:
        raise ValueError("ONNX parity failed for the Isolation Forest: not registering")
    signature = {
        "feature_set_version": FEATURE_SET_VERSION,
        "features": feature_names(FEATURE_SET_VERSION),
        "classes": ["anomaly_score"],
        "opset": {"": OPSET, "ai.onnx.ml": ML_OPSET},
        "kind": "anomaly",
    }
    log_serving_artefacts(onnx_bytes, signature, xf, scores.reshape(-1, 1))

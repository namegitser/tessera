"""Credit early warning: P(covenant breach in the next two quarters) per loan (P08 deep dive §7).

GBM ranks well but its raw probabilities are distorted (scale_pos_weight makes it worse), and the
probability feeds expected loss, so it is calibrated on a LATER slice than training: Platt by
default (small data), isotonic compared. Splits leave a two-quarter gap, because a row's label
looks two quarters ahead and would otherwise overlap the next slice (purging, §8).
"""

import io
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any

import matplotlib

matplotlib.use("Agg")  # headless: no display in jobs or CI
import matplotlib.pyplot as plt
import mlflow
import numpy as np
import xgboost as xgb
from sklearn.metrics import roc_auc_score

from tessera_features.encode import encode
from tessera_models.common.mlflow_utils import start_pinned_run
from tessera_models.credit_early_warning.calibrate import (
    brier,
    brier_skill,
    fit_isotonic,
    fit_platt,
    platt,
)

FEATURE_SET = "borrower_fs_v1"
MODEL = "credit-early-warning"
GAP = timedelta(days=183)  # two quarters


@dataclass(frozen=True)
class CreditResult:
    run_id: str
    version: str
    metrics: dict[str, float]


def split_dates(days: list[date]) -> tuple[list[date], list[date], list[date]]:
    """train | gap | calibration | gap | test, oldest first; test and calibration ~20% each."""
    days = sorted(days)
    n = max(1, len(days) // 5)
    test, cal_pool = days[-n:], days[:-n]
    cal = [d for d in cal_pool if d + GAP < test[0]][-n:]
    train = [d for d in cal_pool if d + GAP < cal[0]] if cal else []
    return train, cal, test


def reliability(p: np.ndarray, y: np.ndarray, bins: int = 10) -> list[dict[str, float]]:
    """Mean predicted vs observed rate per probability decile (the diagonal = calibrated)."""
    edges = np.linspace(0, 1, bins + 1)
    idx = np.clip(np.digitize(p, edges) - 1, 0, bins - 1)
    return [
        {
            "bin": float(edges[b]),
            "n": int((idx == b).sum()),
            "mean_predicted": float(p[idx == b].mean()),
            "observed": float(y[idx == b].mean()),
        }
        for b in range(bins)
        if (idx == b).any()
    ]


def _plot(curves: dict[str, list[dict[str, float]]]) -> bytes:
    fig, ax = plt.subplots(figsize=(5, 5))
    ax.plot([0, 1], [0, 1], "k--", label="perfect")
    for name, pts in curves.items():
        ax.plot([q["mean_predicted"] for q in pts], [q["observed"] for q in pts], "o-", label=name)
    ax.set_xlabel("mean predicted"), ax.set_ylabel("observed rate"), ax.legend()
    buf = io.BytesIO()
    fig.savefig(buf, format="png", dpi=90)
    plt.close(fig)
    return buf.getvalue()


def _torch_preds(
    parts: dict[str, list[dict[str, Any]]], xy: dict[str, tuple[np.ndarray, np.ndarray]], seed: int
) -> dict[str, np.ndarray]:
    """MLP and GRU on the same split; early stopping and Platt both on the calibration slice."""
    from tessera_models.credit_early_warning import torch_models as tm

    (x, y), (xc, yc), (xt, _) = xy["train"], xy["cal"], xy["test"]
    out = {}
    mlp = tm.fit(tm.MLP(x.shape[1]), x, y, xc, yc, seed)
    a, b = fit_platt(tm.predict(mlp, xc), yc)
    out["mlp"] = platt(tm.predict(mlp, xt), a, b)
    allrows = parts["train"] + parts["cal"] + parts["test"]
    seqs = tm.sequences(allrows, np.vstack([x, xc, xt]))
    s_tr, s_c, s_t = seqs[: len(x)], seqs[len(x) : len(x) + len(xc)], seqs[len(x) + len(xc) :]
    gru = tm.fit(tm.BorrowerGRU(x.shape[1]), s_tr, y, s_c, yc, seed)
    a, b = fit_platt(tm.predict(gru, s_c), yc)
    out["gru"] = platt(tm.predict(gru, s_t), a, b)
    return out


def train_credit(
    rows: list[dict[str, Any]],
    snapshot_ids: dict[str, int],
    seed: int = 42,
    artifact_root: str | None = None,
) -> CreditResult:
    """`rows`: borrower_features joined to borrower_labels (label known by the training cutoff)."""
    tr_d, cal_d, te_d = split_dates(list({r["as_of_date"] for r in rows}))
    parts = {
        k: [r for r in rows if r["as_of_date"] in set(ds)]
        for k, ds in (("train", tr_d), ("cal", cal_d), ("test", te_d))
    }
    xy = {
        k: (
            np.array([encode(r, FEATURE_SET) for r in v], dtype=np.float32),
            np.array([int(r["label_breach_2q"]) for r in v]),
        )
        for k, v in parts.items()
    }
    (x, y), (xc, yc), (xt, yt) = xy["train"], xy["cal"], xy["test"]
    pos = max(1, int(y.sum()))
    params = {
        "objective": "binary:logistic",
        "eta": 0.05,
        "max_depth": 3,
        "subsample": 0.8,
        "scale_pos_weight": (len(y) - pos) / pos,
        "seed": seed,
        "nthread": 2,
    }
    booster = xgb.train(params, xgb.DMatrix(x, label=y), num_boost_round=300)
    raw_c, raw_t = booster.predict(xgb.DMatrix(xc)), booster.predict(xgb.DMatrix(xt))
    a, b = fit_platt(raw_c, yc)
    iso = fit_isotonic(raw_c, yc)
    preds = {"raw": raw_t, "platt": platt(raw_t, a, b), "isotonic": iso.predict(raw_t)}
    preds |= _torch_preds(parts, xy, seed)
    metrics = {f"brier_{k}": brier(p, yt) for k, p in preds.items()}
    metrics |= {f"auc_{k}": float(roc_auc_score(yt, p)) for k, p in preds.items()}
    metrics["brier_skill_platt"] = brier_skill(preds["platt"], yt)
    with start_pinned_run(MODEL, snapshot_ids, FEATURE_SET, artifact_root) as run:
        mlflow.log_params(
            {
                "platt_a": a,
                "platt_b": b,
                "train_window": f"{tr_d[0]}..{tr_d[-1]}",
                "calibration_window": f"{cal_d[0]}..{cal_d[-1]}",
                "test_window": f"{te_d[0]}..{te_d[-1]}",
                "seed": seed,
            }
        )
        mlflow.log_metrics(metrics)
        curves = {k: reliability(p, yt) for k, p in preds.items()}
        mlflow.log_dict(curves, "reliability.json")
        mlflow.log_image(plt.imread(io.BytesIO(_plot(curves)), format="png"), "reliability.png")
        info = mlflow.xgboost.log_model(booster, name="model", registered_model_name=MODEL)
    return CreditResult(run.info.run_id, str(info.registered_model_version), metrics)

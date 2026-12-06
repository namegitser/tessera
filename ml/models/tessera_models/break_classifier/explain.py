"""TreeSHAP explanations for the break classifier (P08 deep dive §5).

XGBoost computes exact path-dependent Shapley values natively (pred_contribs). For multi:softprob
they are in margin (log-odds) space, one set per class; efficiency means bias + sum of the
contributions equals that class's margin. The stored explanation is the predicted class's top 5.
"""

from typing import Any

import numpy as np
import xgboost as xgb

from tessera_features.encode import feature_names


def contributions(model: xgb.Booster, x: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """(contribs of shape rows x classes x (features + bias), margins of shape rows x classes)."""
    dm = xgb.DMatrix(x)
    limit = (0, model.best_iteration + 1)
    contribs = model.predict(dm, pred_contribs=True, iteration_range=limit)
    margins = model.predict(dm, output_margin=True, iteration_range=limit)
    return contribs, margins


def shap_top(
    row_contribs: np.ndarray, x_row: np.ndarray, version: str, predicted: int, k: int = 5
) -> list[dict[str, Any]]:
    """Top-k features by |SHAP| for the predicted class, with their raw values (bias excluded)."""
    names = feature_names(version)
    phi = row_contribs[predicted, :-1]
    order = np.argsort(-np.abs(phi))[:k]
    return [
        {
            "feature": names[i],
            "value": None if np.isnan(x_row[i]) else float(x_row[i]),
            "shap": round(float(phi[i]), 4),
        }
        for i in order
    ]

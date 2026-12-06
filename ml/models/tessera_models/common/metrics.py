"""Classification metrics for imbalanced break causes (P08 deep dive §4).

Macro-F1 weights every class equally (60% of breaks are TIMING, so accuracy flatters); per-class
recall is reported because a missed MISSED_CORP_ACTION costs more than a missed TIMING; top-2
accuracy matches how predictions are used (the break agent tests two hypotheses).
"""

import numpy as np
from sklearn.metrics import f1_score


def macro_f1(y_true: np.ndarray, y_pred: np.ndarray, n_classes: int) -> float:
    """Unweighted mean F1 over the classes present in the test set (absent ones have no support)."""
    present = sorted({int(c) for c in y_true} & set(range(n_classes)))
    return float(f1_score(y_true, y_pred, labels=present, average="macro", zero_division=0))


def per_class_recall(y_true: np.ndarray, y_pred: np.ndarray, n_classes: int) -> list[float]:
    """Recall per class index; NaN for a class with no examples in the test set."""
    out = []
    for c in range(n_classes):
        support = y_true == c
        out.append(float(np.mean(y_pred[support] == c)) if support.any() else float("nan"))
    return out


def top_k_accuracy(y_true: np.ndarray, proba: np.ndarray, k: int) -> float:
    top = np.argsort(-proba, axis=1)[:, :k]
    return float(np.mean([y in row for y, row in zip(y_true, top, strict=True)]))

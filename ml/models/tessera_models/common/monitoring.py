"""Daily model monitoring (P08 step 20; deep dive §11). Non-blocking: it reports, never gates.

1. Feature drift: PSI per numeric feature, live window vs the training reference.
2. Prediction drift: PSI of the predicted-class shares vs the training label shares.
3. Performance as labels arrive: macro-F1 over predictions whose label is now known.
With ~7 breaks a day, the live window is 20 business days, or noise alone would trip alerts.
"""

from collections import Counter
from typing import Any

import numpy as np

from tessera_models.common.drift import ALERT, psi, psi_from_shares
from tessera_models.common.metrics import macro_f1

WINDOW_BD = 20


def feature_drift(
    reference: list[dict[str, Any]], live: list[dict[str, Any]], features: list[str]
) -> dict[str, float]:
    out = {}
    for f in features:
        ref = np.array([r[f] for r in reference if r.get(f) is not None], dtype=float)
        cur = np.array([r[f] for r in live if r.get(f) is not None], dtype=float)
        if len(ref) >= 10 and len(cur) >= 10:  # too few values: no honest PSI
            out[f] = round(psi(ref, cur), 4)
    return out


def prediction_drift(reference_labels: list[str], predicted: list[str]) -> float | None:
    if not reference_labels or not predicted:
        return None
    classes = sorted(set(reference_labels) | set(predicted))
    ref, cur = Counter(reference_labels), Counter(predicted)
    return round(
        psi_from_shares(
            [ref[c] / len(reference_labels) for c in classes],
            [cur[c] / len(predicted) for c in classes],
        ),
        4,
    )


def rolling_macro_f1(pairs: list[tuple[str, str]], classes: list[str]) -> float | None:
    """(true label, predicted) for predictions whose label has arrived."""
    if not pairs:
        return None
    y = np.array([classes.index(t) for t, _ in pairs])
    p = np.array([classes.index(q) for _, q in pairs])
    return round(macro_f1(y, p, len(classes)), 4)


def alerts(drift: dict[str, float]) -> list[str]:
    return sorted(f for f, v in drift.items() if v > ALERT)

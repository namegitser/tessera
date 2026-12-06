"""Champion-challenger promotion statistics (P09 step 15; deep dive §9; blueprint §8.7.6).

McNemar's test uses only the paired cases where the two models disagree on correctness: b =
champion right / challenger wrong, c = the reverse. chi2 = (|b - c| - 1)^2 / (b + c) with Edwards'
continuity correction, ~chi2(1); when b + c < 25 the exact two-sided binomial test is used.
McNemar tests top-1 correctness, not macro-F1, so the rule is two conditions plus guards:
macro-F1 higher AND McNemar significant on >= 500 labelled pairs, no class recall down > 2 pts,
challenger p99 within the SLO. A paired bootstrap CI on the macro-F1 difference is reported.
"""

from dataclasses import dataclass

import numpy as np
from scipy.stats import binomtest, chi2

from tessera_models.common.metrics import macro_f1, per_class_recall

MIN_CASES = 500
ALPHA = 0.05


@dataclass(frozen=True)
class McNemar:
    b: int
    c: int
    statistic: float
    p_value: float
    significant: bool
    method: str  # chi2 or exact


@dataclass(frozen=True)
class Decision:
    promote: bool
    reasons: list[str]
    mcnemar: McNemar
    macro_f1_champion: float
    macro_f1_challenger: float


def mcnemar(b: int, c: int) -> McNemar:
    if b + c == 0:
        return McNemar(b, c, 0.0, 1.0, False, "none")
    if b + c < 25:
        p = float(binomtest(min(b, c), b + c, 0.5).pvalue)
        return McNemar(b, c, float(min(b, c)), p, p < ALPHA, "exact")
    stat = (abs(b - c) - 1) ** 2 / (b + c)
    p = float(chi2.sf(stat, df=1))
    return McNemar(b, c, stat, p, p < ALPHA, "chi2")


def bootstrap_macro_f1_diff(
    y: np.ndarray,
    champ: np.ndarray,
    chall: np.ndarray,
    n_classes: int,
    n_boot: int = 1000,
    seed: int = 0,
) -> tuple[float, float]:
    """95% CI of macro-F1(challenger) - macro-F1(champion), resampling the PAIRS together."""
    rng = np.random.default_rng(seed)
    diffs = []
    for _ in range(n_boot):
        i = rng.integers(0, len(y), len(y))
        diffs.append(macro_f1(y[i], chall[i], n_classes) - macro_f1(y[i], champ[i], n_classes))
    lo, hi = np.percentile(diffs, [2.5, 97.5])
    return float(lo), float(hi)


def decide(
    y: np.ndarray,
    champ: np.ndarray,
    chall: np.ndarray,
    n_classes: int,
    p99_ms: float,
    slo_ms: float,
) -> Decision:
    if len(y) == 0:  # nothing labelled yet: no evidence, keep the champion
        return Decision(
            False, [f"0 labelled pairs: needs at least {MIN_CASES}"], mcnemar(0, 0), 0.0, 0.0
        )
    b = int(np.sum((champ == y) & (chall != y)))
    c = int(np.sum((champ != y) & (chall == y)))
    test = mcnemar(b, c)
    f1_a, f1_b = macro_f1(y, champ, n_classes), macro_f1(y, chall, n_classes)
    reasons = []
    if len(y) < MIN_CASES:
        reasons.append(f"{len(y)} labelled pairs: needs at least {MIN_CASES}")
    if f1_b <= f1_a:
        reasons.append(f"macro-F1 {f1_b:.4f} not above the champion's {f1_a:.4f}")
    if not test.significant:
        reasons.append(f"McNemar not significant (p = {test.p_value:.3f}, b = {b}, c = {c})")
    for k, (ra, rb) in enumerate(
        zip(
            per_class_recall(y, champ, n_classes),
            per_class_recall(y, chall, n_classes),
            strict=True,
        )
    ):
        if not (np.isnan(ra) or np.isnan(rb)) and (rb - ra) * 100 < -2:
            reasons.append(f"class {k} recall {(rb - ra) * 100:+.1f} pts")
    if p99_ms > slo_ms:
        reasons.append(f"challenger p99 {p99_ms:.1f} ms over the {slo_ms:.0f} ms SLO")
    return Decision(not reasons, reasons, test, f1_a, f1_b)

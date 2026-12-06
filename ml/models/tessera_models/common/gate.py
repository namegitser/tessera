"""The promotion rule (P08 deep dive §10; blueprint §8.6).

A candidate passes only if it is better than the champion on the fixed holdout (macro-F1 strictly
higher) and not worse on any class by more than 2 percentage points of recall. Passing tags the
version VALIDATED; a human still moves @champion.
"""

from dataclasses import dataclass

MAX_CLASS_DROP_PTS = 2.0
CI_MACRO_SLACK_PTS = 0.5  # CI asks "did this change make the model worse?", not "is it better?"


@dataclass(frozen=True)
class GateMetrics:
    macro_f1: float
    recall: dict[str, float]  # per class, 0..1


@dataclass(frozen=True)
class Verdict:
    passed: bool
    reason: str


def gate(
    candidate: GateMetrics, champion: GateMetrics | None, require_gain: bool = True
) -> Verdict:
    """require_gain=True: the promotion rule. False: the CI non-regression check, where the same
    model retrained on the same fixture must pass (macro-F1 within 0.5 pts, same class rule)."""
    if champion is None:
        return Verdict(True, "no champion yet: the first version is validated on its own metrics")
    gain = (candidate.macro_f1 - champion.macro_f1) * 100
    if (gain <= 0) if require_gain else (gain < -CI_MACRO_SLACK_PTS):
        return Verdict(False, f"macro-F1 {gain:+.1f} pts vs champion: not better on the holdout")
    for cls, before in sorted(champion.recall.items()):
        after = candidate.recall.get(cls)
        if after is None:
            return Verdict(False, f"recall_{cls} missing for the candidate")
        drop = (after - before) * 100
        if drop < -MAX_CLASS_DROP_PTS:
            return Verdict(False, f"recall_{cls} {drop:+.1f} pts (limit -{MAX_CLASS_DROP_PTS:.0f})")
    return Verdict(True, f"macro-F1 {gain:+.1f} pts and no class worse by more than 2 pts")

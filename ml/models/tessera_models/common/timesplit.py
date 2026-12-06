"""Expanding-window time splits with an embargo gap and a carved-out holdout (P08 deep dive §8).

Random K-fold would leak the future into training. Each fold trains on every usable day before
its validation window minus the gap; holdout days never appear in any fold, so a weekly retrain
cannot quietly train on the fixed holdout.
"""

from collections.abc import Callable, Iterable
from datetime import date, timedelta


def expanding_folds(
    days: Iterable[date],
    n_folds: int,
    valid_days: int,
    gap_days: int,
    holdout: set[date],
    classes_of: Callable[[list[date]], set[str]] | None = None,
) -> list[tuple[list[date], list[date]]]:
    """(train days, validation days) per fold, oldest first. With `classes_of`, a fold whose
    training window misses a class seen in the data is dropped (its days join the next fold's
    training window): folds widen, they never fall back to shuffling."""
    usable = sorted(set(days) - holdout)
    everything = classes_of(usable) if classes_of else set()
    folds = []
    for i in range(n_folds, 0, -1):
        end = len(usable) - (i - 1) * valid_days
        valid = usable[max(0, end - valid_days) : end]
        if not valid:
            continue
        train = [d for d in usable if d + timedelta(days=gap_days) < valid[0]]
        if not train or (classes_of and everything - classes_of(train)):
            continue
        folds.append((train, valid))
    return folds

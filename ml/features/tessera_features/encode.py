"""Feature row -> model input vector, one encoder for training and serving (P08 deep dive §1, §4).

Order and vocabularies come from feature_sets.yaml. Missing numerics stay NaN: XGBoost learns a
default direction for them (deep dive §3), and the logistic baseline imputes inside its pipeline.
"""

import math
from functools import cache
from pathlib import Path
from typing import Any

import yaml

FEATURE_SETS = Path(__file__).with_name("feature_sets.yaml")


@cache
def feature_set(version: str) -> dict[str, Any]:
    sets: dict[str, Any] = yaml.safe_load(FEATURE_SETS.read_text())
    return sets[version]


def feature_names(version: str) -> list[str]:
    fs = feature_set(version)
    names = [*fs["numeric"], *fs["boolean"]]
    for col, values in fs["one_hot"].items():
        names += [f"{col}={v}" for v in values] + [f"{col}=OTHER"]
    return names


def encode(row: dict[str, Any], version: str) -> list[float]:
    fs = feature_set(version)
    out = [math.nan if row.get(c) is None else float(row[c]) for c in fs["numeric"]]
    out += [1.0 if row.get(c) else 0.0 for c in fs["boolean"]]
    for col, values in fs["one_hot"].items():
        value = row.get(col)
        out += [1.0 if value == v else 0.0 for v in values] + [0.0 if value in values else 1.0]
    return out

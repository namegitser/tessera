"""ml_scoring (P08 step 19; acceptance test test_scoring_idempotent).

Price scoring twice for one date gives the same verdicts and no new silver versions; without a
champion it says so and falls back to fitting the day's universe (recorded as model 'day-fit').
"""

from datetime import date
from pathlib import Path
from typing import Any

import numpy as np
import pytest
from pyspark.sql import SparkSession

from engine_fixtures import insert
from spark_jobs.ml_score.score import PRICE_QUALITY, run

DAY = date(2026, 3, 17)


def _row(i: int, ret: float) -> dict[str, Any]:
    return {"security_id": f"S{i:03d}", "as_of_date": DAY, "as_of_ts": None, "ret_1d": ret,
            "ret_z_own": ret / 0.01, "ret_vs_sector": ret, "ret_vs_beta_index": ret,
            "days_unchanged": 0, "pct_outside_52w": 0.0, "ca_flag": False,
            "feature_set_version": "price_fs_v1"}  # fmt: skip


@pytest.fixture
def scored(
    spark: SparkSession, tables: list[str], tmp_path: Path, monkeypatch: Any
) -> SparkSession:
    from datetime import UTC, datetime

    monkeypatch.setenv("MLFLOW_TRACKING_URI", f"sqlite:///{tmp_path}/m.db")
    rng = np.random.default_rng(2)
    rows = [_row(i, float(rng.normal(0, 0.01))) for i in range(60)]
    rows[7] = _row(7, 0.4)  # a fat finger
    for r in rows:
        r["as_of_ts"] = datetime(2026, 3, 18, 1, 30, tzinfo=UTC)
        r["_computed_at"] = r["as_of_ts"]
    insert(spark, "tessera.ml_features.price_anomaly_features", rows)
    return spark


def _current(spark: SparkSession) -> list[tuple[Any, ...]]:
    cols = ["security_id", "quality_flag", "rule_hits", "anomaly_rank", "model_version"]
    return sorted(
        tuple(r) for r in spark.table(PRICE_QUALITY).where("is_current").select(*cols).collect()
    )


def test_price_scoring_is_idempotent(scored: SparkSession) -> None:
    first = run(scored, "prices", DAY)
    assert first.startswith("prices: 60 scored") and "60 new versions" in first
    before = _current(scored)
    assert ("S007", "SUSPECT", "LARGE_MOVE", 1, "day-fit") in before
    second = run(scored, "prices", DAY)
    assert "0 new versions" in second
    assert _current(scored) == before
    assert scored.table(PRICE_QUALITY).count() == 60  # nothing duplicated, nothing closed


def test_no_champion_means_nothing_scored_for_breaks(scored: SparkSession) -> None:
    assert run(scored, "breaks", DAY).startswith("breaks: nothing scored")

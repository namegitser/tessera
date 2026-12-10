"""Feast definitions (P09 step 9; deep dive §6).

Feature views join on `as_of_ts`, the knowledge cutoff k(D) from Phase 08, never on a business date,
so Feast's point-in-time join inherits the bitemporal guarantee. The on-demand view calls the ONE
shared definition in tessera_features (training uses the same function).
"""

from datetime import timedelta
from pathlib import Path

import pandas as pd
from feast import Entity, FeatureView, Field, FileSource, RequestSource
from feast.on_demand_feature_view import on_demand_feature_view
from feast.types import Float64, Int64, String

from tessera_features.price_features import tick_return_z

OFFLINE = Path(__file__).resolve().parents[3] / "data" / "feast" / "offline"

security = Entity(name="security", join_keys=["security_id"])
brk = Entity(name="break", join_keys=["break_id"])

price_stats = FeatureView(
    name="price_stats",
    entities=[security],
    ttl=timedelta(days=3),  # a Monday tick still sees Friday's close
    schema=[
        Field(name="prev_close", dtype=Float64),
        Field(name="ewma_vol_daily", dtype=Float64),
        Field(name="ret_1d", dtype=Float64),
        Field(name="ret_z_own", dtype=Float64),
        Field(name="ret_vs_sector", dtype=Float64),
        Field(name="ret_vs_beta_index", dtype=Float64),
        Field(name="vendor_disagreement_bp", dtype=Float64),
        Field(name="days_unchanged", dtype=Int64),
        Field(name="pct_outside_52w", dtype=Float64),
    ],
    source=FileSource(
        name="price_anomaly_features",
        path=str(OFFLINE / "price_anomaly_features"),
        timestamp_field="as_of_ts",
    ),
)

break_stats = FeatureView(
    name="break_stats",
    entities=[brk],
    ttl=timedelta(days=3),
    schema=[
        Field(name="security_type", dtype=String),
        Field(name="days_since_trade", dtype=Int64),
        Field(name="ca_within_3d", dtype=Int64),
        Field(name="unsettled_qty_match", dtype=Int64),
        Field(name="sec_break_rate_60d", dtype=Float64),
        Field(name="existed_yesterday", dtype=Int64),
    ],
    source=FileSource(
        name="break_features", path=str(OFFLINE / "break_features"), timestamp_field="as_of_ts"
    ),
)

tick = RequestSource(name="tick", schema=[Field(name="tick_price", dtype=Float64)])


@on_demand_feature_view(
    sources=[price_stats, tick], schema=[Field(name="tick_ret_z", dtype=Float64)], mode="pandas"
)
def tick_features(df: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame(index=df.index)
    out["tick_ret_z"] = [
        tick_return_z(p, c, v)
        for p, c, v in zip(df["tick_price"], df["prev_close"], df["ewma_vol_daily"], strict=True)
    ]
    return out

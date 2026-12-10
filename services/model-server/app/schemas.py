"""Request and response models: the /v1 contract (P09 deep dive §4).

The OpenAPI document is generated from these and committed to
contracts/openapi/model-server.v1.json;
a spec fails if they drift apart. Decimals travel as strings, so no precision is lost before the
deliberate float32 conversion at the model boundary; money is never computed here.
"""

from datetime import datetime
from typing import Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field

Decimal = Field(pattern=r"^-?\d{1,28}(\.\d{1,10})?$", description="decimal as a string")


class BreakPayload(BaseModel):
    """A reconciliation break. Context fields (normally from the feature store) are optional:
    when one is missing the model sees NaN and the response says degraded=true."""

    model_config = ConfigDict(extra="forbid")
    kind: Literal["break"]  # required: it selects the entity type (the discriminator)
    break_id: str = Field(min_length=1, max_length=128)
    counterparty_id: str = Field(min_length=1, max_length=64)
    break_kind: Literal["QUANTITY", "PRICE", "MARKET_VALUE", "CASH", "ONE_SIDED"]
    security_type: str | None = Field(default=None, max_length=32)
    our_qty: str | None = Decimal
    their_qty: str | None = Decimal
    our_price: str | None = Decimal
    their_price: str | None = Decimal
    amount_base: str = Decimal
    qty_effect: str | None = Decimal
    days_since_trade: int | None = Field(default=None, ge=0, le=100_000)
    ca_within_3d: bool | None = None
    unsettled_qty_match: bool | None = None
    sec_break_rate_60d: float | None = Field(default=None, ge=0, le=1)
    existed_yesterday: bool | None = None


class PricePayload(BaseModel):
    """One security's price-quality features for the day."""

    model_config = ConfigDict(extra="forbid")
    kind: Literal["price"]
    security_id: str = Field(min_length=1, max_length=64)
    ret_1d: float | None = Field(default=None, ge=-10, le=10)
    ret_z_own: float | None = Field(default=None, ge=-1e6, le=1e6)
    ret_vs_sector: float | None = Field(default=None, ge=-10, le=10)
    ret_vs_beta_index: float | None = Field(default=None, ge=-10, le=10)
    vendor_disagreement_bp: float | None = Field(default=None, ge=0, le=1e6)
    days_unchanged: int = Field(default=0, ge=0, le=100_000)
    pct_outside_52w: float | None = Field(default=None, ge=0, le=1e6)
    ca_flag: bool = False
    tick_price: float | None = Field(
        default=None, gt=0, le=1e9, description="score an intraday tick"
    )
    prev_close: float | None = Field(
        default=None, gt=0, le=1e9, description="context: last official close"
    )
    ewma_vol_daily: float | None = Field(
        default=None, gt=0, le=10, description="context: daily volatility"
    )


Entity = BreakPayload | PricePayload


class PredictRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    request_id: UUID = Field(default_factory=uuid4)
    entity: Entity = Field(discriminator="kind")
    model_version: int | None = Field(default=None, ge=1, description="pin for audits and replays")


class BatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    request_id: UUID = Field(default_factory=uuid4)
    items: list[Entity] = Field(min_length=1, max_length=1000)
    model_version: int | None = Field(default=None, ge=1)


class PredictResponse(BaseModel):
    request_id: UUID
    model_name: str
    model_version: int
    feature_set_version: str
    prediction: str
    probabilities: dict[str, float]
    served_by: Literal["champion", "challenger", "fallback"]
    degraded: bool
    latency_ms: float


class BatchResponse(BaseModel):
    request_id: UUID
    model_name: str
    model_version: int
    results: list[PredictResponse]


class Contribution(BaseModel):
    feature: str
    value: float | None
    shap: float


class ExplainResponse(BaseModel):
    request_id: UUID
    model_name: str
    model_version: int
    predicted_class: str
    bias: float
    margin: float
    contributions: list[Contribution]


class ModelInfo(BaseModel):
    name: str
    version: int
    aliases: list[str]
    feature_set_version: str
    kind: str
    training_snapshot_ids: dict[str, str]
    metrics: dict[str, float]
    loaded_at: datetime
    previous_version: int | None = Field(default=None, description="kept 15 min for rollback")


class ModelList(BaseModel):
    models: list[ModelInfo]


class Problem(BaseModel):
    """RFC 7807 problem details."""

    type: str = "about:blank"
    title: str
    status: int
    detail: str

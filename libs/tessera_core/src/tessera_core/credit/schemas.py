"""Extraction schemas, one per notice type (P10 deep dive §5, step 10).

Money and rates are Decimal (Pydantic converts the JSON strings; a JSON number never becomes a
float). Rates are percent as written ("11.30" for 11.30%). loan_reference is copied as written and
mapped to a loan_id in code, never by the model. Every value carries a verbatim quote (evidence).
"""

from datetime import date
from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class Evidence(BaseModel):
    field: str
    quote: str = Field(description="exact text copied from the document for this value")


class Notice(BaseModel):
    model_config = ConfigDict(extra="forbid")
    doc_type: str  # each subclass narrows it to its Literal
    loan_reference: str
    currency: str = "USD"
    effective_date: date
    evidence: list[Evidence]


class RateResetNotice(Notice):
    doc_type: Literal["RATE_RESET"] = "RATE_RESET"
    principal: Decimal
    reference_rate_pct: Decimal
    spread_pct: Decimal
    floor_pct: Decimal | None = None
    all_in_rate_pct: Decimal
    period_start: date
    period_end: date
    stated_days: int | None = None
    interest_amount: Decimal


class DrawdownNotice(Notice):
    doc_type: Literal["DRAWDOWN"] = "DRAWDOWN"
    amount: Decimal
    principal_before: Decimal
    principal_after: Decimal
    commitment: Decimal


class RepaymentNotice(Notice):
    doc_type: Literal["REPAYMENT"] = "REPAYMENT"
    principal_repaid: Decimal
    interest_paid: Decimal
    principal_before: Decimal | None = None
    principal_after: Decimal


class FeeNotice(Notice):
    doc_type: Literal["FEE"] = "FEE"
    fee_type: str
    basis: Decimal
    fee_rate_pct: Decimal
    days: int
    amount: Decimal


class PikNotice(Notice):
    doc_type: Literal["PIK"] = "PIK"
    pik_rate_pct: Decimal
    pik_amount: Decimal
    principal_before: Decimal
    new_principal: Decimal


SCHEMAS: dict[str, type[Notice]] = {
    "RATE_RESET": RateResetNotice,
    "DRAWDOWN": DrawdownNotice,
    "REPAYMENT": RepaymentNotice,
    "FEE": FeeNotice,
    "PIK": PikNotice,
}

"""Typed, read-only risk functions for the MCP server (P07 step 14; blueprint §10.3).

Phase 11 wraps `get_risk` and `run_stress_test` as MCP tools. They only READ risk results and
exposures through a `RiskStore`; nothing here writes anything. `CustomShocks` bounds are a
guardrail: an LLM that sends equity_pct = −15 (meaning −15%, written as −1,500%) gets a validation
error instead of a USD 2 million "loss". The store that reads risk_mart lives with the MCP server
(Phase 11); tests use `InMemoryStore`.
"""

from collections.abc import Mapping
from datetime import date
from decimal import Decimal
from typing import Any, Literal, Protocol

from pydantic import BaseModel, Field, field_validator

from tessera_risk.stress import hypothetical, load_scenario

Rows = list[dict[str, Any]]


class CustomShocks(BaseModel):
    equity_pct: float = Field(0.0, ge=-0.9, le=0.9)  # −0.15 = equities −15%
    fx_pct: dict[str, float] = {}  # {"INR": -0.10}: USD value of INR −10%
    sofr_bp: float = Field(0.0, ge=-500, le=1000)
    credit_spread_bp: float = Field(0.0, ge=-500, le=2000)

    @field_validator("fx_pct")
    @classmethod
    def _fx_bounds(cls, v: dict[str, float]) -> dict[str, float]:
        bad = {ccy: pct for ccy, pct in v.items() if not -0.9 <= pct <= 0.9}
        if bad:
            raise ValueError(f"fx_pct must be fractions in [-0.9, 0.9], got {bad}")
        return v


class StressLine(BaseModel):
    security_id: str | None
    pnl_base: Decimal


class StressResult(BaseModel):
    book_id: str
    business_date: date
    scenario: str
    total_pnl_base: Decimal
    lines: list[StressLine]
    method: str


class RiskStore(Protocol):
    def exposures(self, book_id: str, d: date) -> Rows: ...
    def var_results(self, book_id: str, d: date) -> Rows: ...
    def factor_exposures(self, book_id: str, d: date) -> Rows: ...
    def stress_results(self, book_id: str, d: date, scenario: str) -> Rows: ...


class InMemoryStore:
    """A RiskStore over dictionaries keyed by (book, date[, scenario]): tests and notebooks."""

    def __init__(
        self,
        exposures: Mapping[tuple[str, date], Rows] | None = None,
        var_results: Mapping[tuple[str, date], Rows] | None = None,
        factor_exposures: Mapping[tuple[str, date], Rows] | None = None,
        stress_results: Mapping[tuple[str, date, str], Rows] | None = None,
    ) -> None:
        self.exposures_ = exposures or {}
        self.var_results_ = var_results or {}
        self.factor_exposures_ = factor_exposures or {}
        self.stress_results_ = stress_results or {}

    def exposures(self, book_id: str, d: date) -> Rows:
        return list(self.exposures_.get((book_id, d), []))

    def var_results(self, book_id: str, d: date) -> Rows:
        return list(self.var_results_.get((book_id, d), []))

    def factor_exposures(self, book_id: str, d: date) -> Rows:
        return list(self.factor_exposures_.get((book_id, d), []))

    def stress_results(self, book_id: str, d: date, scenario: str) -> Rows:
        return list(self.stress_results_.get((book_id, d, scenario), []))


def get_risk(
    book_id: str,
    business_date: date,
    metric: Literal["VAR", "ES", "EXPOSURES", "FACTOR"],
    store: RiskStore,
) -> dict[str, Any]:
    """Read-only risk numbers for one book and date."""
    if metric in ("VAR", "ES"):
        rows = store.var_results(book_id, business_date)
    elif metric == "EXPOSURES":
        rows = store.exposures(book_id, business_date)
    else:
        rows = store.factor_exposures(book_id, business_date)
    return {"book_id": book_id, "business_date": business_date, "metric": metric, "rows": rows}


def run_stress_test(
    book_id: str,
    business_date: date,
    scenario: str | None = None,
    shocks: CustomShocks | None = None,
    *,
    store: RiskStore,
) -> StressResult:
    """A named scenario (scenarios/*.yaml) or custom shocks, on today's exposures."""
    if (scenario is None) == (shocks is None):
        raise ValueError("give exactly one of scenario or shocks")
    if scenario is not None:
        spec = load_scenario(scenario)
        if spec["type"] == "HISTORICAL":  # replayed nightly by risk_daily: read, don't recompute
            stored = store.stress_results(book_id, business_date, scenario)
            lines = [StressLine(security_id=r["security_id"], pnl_base=r["pnl_base"])
                     for r in stored if r["security_id"] is not None]  # fmt: skip
            total = sum((ln.pnl_base for ln in lines), Decimal(0))
            return StressResult(book_id=book_id, business_date=business_date, scenario=scenario,
                                total_pnl_base=total, lines=lines, method="LINEAR")  # fmt: skip
        shocks = CustomShocks(**spec["shocks"])
    assert shocks is not None  # noqa: S101 (narrowing for mypy; guaranteed above)
    pairs = hypothetical(store.exposures(book_id, business_date), shocks)
    lines = [StressLine(security_id=s, pnl_base=p) for s, p in pairs]
    return StressResult(
        book_id=book_id, business_date=business_date, scenario=scenario or "CUSTOM",
        total_pnl_base=sum((p for _, p in pairs), Decimal(0)), lines=lines, method="LINEAR",
    )  # fmt: skip

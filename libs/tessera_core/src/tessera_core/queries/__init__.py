"""The one read path for business data (blueprint §10.2; P11 deep dive §2).

The MCP server, the agents and the console call these functions, so they all see identical
numbers. Every function takes the Caller first and enforces entitlements twice:
- BEFORE the read: explicit fund/book arguments the caller may not see raise NotEntitledError
  (the MCP layer turns that into an isError result the model can explain);
- AFTER the read: every returned row is checked again (fail closed: an unknown book is dropped).
Results are JSON-ready: money and quantities as strings (Decimal precision survives JSON), dates
ISO, lists capped at LIST_LIMIT rows with `truncated` and `total_rows`.
"""

from datetime import date
from decimal import Decimal
from typing import Any

from tessera_core.entitlements import Caller, NotEntitledError
from tessera_core.queries.backend import Backend
from tessera_core.telemetry import traced

FUND = "TSR-MASTER"
BOOKS = {"TSR-USLS": FUND, "TSR-INEQ": FUND, "TSR-PCRD": FUND}  # book -> fund (reference data)
FUND_LEVEL = {None, "FUND"}  # rows not tied to one book: they need a whole-fund grant
LIST_LIMIT = 50


class NotFoundError(LookupError):
    pass


def require_book(caller: Caller, book_id: str) -> None:
    if book_id not in BOOKS:
        raise NotFoundError(f"unknown book {book_id}; books are {', '.join(sorted(BOOKS))}")
    caller.require(BOOKS[book_id], book_id)


def row_allowed(caller: Caller, row: dict[str, Any]) -> bool:
    if "fund_id" in row:
        return caller.allows(row["fund_id"])
    book = row.get("book_id")
    if book in FUND_LEVEL:
        return caller.allows(FUND)
    return book in BOOKS and caller.allows(BOOKS[book], book)


def jsonable(v: Any) -> Any:
    if isinstance(v, Decimal):
        return f"{v.normalize():f}"
    if isinstance(v, date):
        return v.isoformat()
    return v


def _result(caller: Caller, rows: list[dict[str, Any]], **extra: Any) -> dict[str, Any]:
    allowed = [{k: jsonable(v) for k, v in r.items()} for r in rows if row_allowed(caller, r)]
    return {
        "rows": allowed[:LIST_LIMIT],
        "total_rows": len(allowed),
        "truncated": len(allowed) > LIST_LIMIT,
    } | extra


@traced("queries.get_nav")
def get_nav(
    caller: Caller,
    b: Backend,
    fund_id: str,
    start_date: date,
    end_date: date,
    share_class: str | None = None,
) -> dict[str, Any]:
    caller.require(fund_id)
    rows = [
        r
        for r in b.scan("ops_mart.fact_nav_daily", fund_id=fund_id)
        if start_date <= r["business_date"] <= end_date
        and share_class in (None, r["share_class_id"])
    ]
    keep = (
        "business_date",
        "fund_id",
        "share_class_id",
        "nav",
        "shares_outstanding",
        "nav_per_share",
        "nav_status",
        "nav_version",
        "daily_return",
    )
    rows = sorted(
        ({k: r.get(k) for k in keep} | {"fund_id": r["fund_id"]} for r in rows),
        key=lambda r: (r["business_date"], r["share_class_id"]),
    )
    return _result(
        caller, rows, currency="USD", caveat="Only SIGNED_OFF is official; quote the status."
    )


@traced("queries.get_positions")
def get_positions(caller: Caller, b: Backend, book_id: str, business_date: date) -> dict[str, Any]:
    require_book(caller, book_id)
    rows = b.scan("risk_mart.exposures_daily", book_id=book_id, business_date=business_date)
    keep = (
        "business_date",
        "book_id",
        "security_id",
        "asset_class",
        "quantity",
        "currency",
        "market_value_local",
        "market_value_base",
    )
    rows = [{k: r.get(k) for k in keep} for r in rows]
    total = sum((r["market_value_base"] or Decimal(0) for r in rows), Decimal(0))
    for r in rows:
        r["weight"] = (
            (r["market_value_base"] / total).quantize(Decimal("0.0001")) if total else None
        )
    rows.sort(key=lambda r: -(r["market_value_base"] or Decimal(0)))
    return _result(
        caller,
        rows,
        base_currency="USD",
        total_market_value_base=jsonable(total),
        caveat="market_value_local is in the position currency; only *_base sums across books.",
    )


@traced("queries.explain_pnl")
def explain_pnl(
    caller: Caller, b: Backend, business_date: date, book_id: str | None = None
) -> dict[str, Any]:
    if book_id is None:
        caller.require(FUND)
    else:
        require_book(caller, book_id)
    rows = [
        r
        for r in b.scan("accounting.pnl_attribution", business_date=business_date)
        if book_id is None or r.get("book_id") == book_id
    ]
    rows = [r for r in rows if row_allowed(caller, r)]
    components: dict[str, Decimal] = {}
    by_security: dict[str, Decimal] = {}
    for r in rows:
        components[r["component"]] = components.get(r["component"], Decimal(0)) + r["amount_base"]
        if r.get("security_id"):
            by_security[r["security_id"]] = (
                by_security.get(r["security_id"], Decimal(0)) + r["amount_base"]
            )
    top = sorted(by_security.items(), key=lambda kv: -abs(kv[1]))[:5]
    return {
        "business_date": business_date.isoformat(),
        "book_id": book_id or "FUND",
        "components": {k: jsonable(v) for k, v in sorted(components.items())},
        "total_base": jsonable(sum(components.values(), Decimal(0))),
        "top_contributors": [{"security_id": s, "amount_base": jsonable(v)} for s, v in top],
        "base_currency": "USD",
    }


@traced("queries.get_risk")
def get_risk(
    caller: Caller, b: Backend, book_id: str, business_date: date, metric: str
) -> dict[str, Any]:
    if book_id not in FUND_LEVEL:
        require_book(caller, book_id)
    else:
        caller.require(FUND)
    if metric == "VAR":
        rows = b.scan("risk_mart.var_results", book_id=book_id, business_date=business_date)
        keep = (
            "business_date",
            "book_id",
            "method",
            "confidence",
            "horizon_days",
            "var_base",
            "es_975_base",
            "window_days",
            "model_version",
        )
        return _result(
            caller, [{k: r.get(k) for k in keep} for r in rows], metric=metric, base_currency="USD"
        )
    rows = b.scan("risk_mart.exposures_daily", book_id=book_id, business_date=business_date)
    keep = (
        "business_date",
        "book_id",
        "security_id",
        "asset_class",
        "market_value_base",
        "beta_mkt",
        "spread_duration",
        "principal_outstanding",
        "undrawn_commitment",
    )
    return _result(
        caller, [{k: r.get(k) for k in keep} for r in rows], metric=metric, base_currency="USD"
    )


@traced("queries.run_stress_test")
def run_stress_test(
    caller: Caller, b: Backend, book_id: str, business_date: date, scenario_id: str | None = None
) -> dict[str, Any]:
    if book_id not in FUND_LEVEL:
        require_book(caller, book_id)
    else:
        caller.require(FUND)
    rows = [
        r
        for r in b.scan("risk_mart.stress_results", book_id=book_id, business_date=business_date)
        if scenario_id in (None, r["scenario_id"])
    ]
    totals: dict[str, Decimal] = {}
    for r in rows:
        totals[r["scenario_id"]] = totals.get(r["scenario_id"], Decimal(0)) + r["pnl_base"]
    keep = ("scenario_id", "scenario_type", "security_id", "pnl_base", "shocks", "method")
    out = _result(caller, [{k: r.get(k) for k in keep} | {"book_id": book_id} for r in rows])
    out["total_loss_by_scenario"] = {k: jsonable(v) for k, v in sorted(totals.items())}
    out["base_currency"] = "USD"
    return out


@traced("queries.list_breaks")
def list_breaks(
    caller: Caller,
    b: Backend,
    business_date: date | None = None,
    status: str | None = None,
    book_id: str | None = None,
    counterparty_id: str | None = None,
    min_amount: Decimal | None = None,
    min_age_days: int | None = None,
) -> dict[str, Any]:
    if book_id is not None:
        require_book(caller, book_id)
    rows = b.scan("recon.breaks")
    if business_date is None and rows:
        business_date = max(r["business_date"] for r in rows)
    rows = [
        r
        for r in rows
        if r["business_date"] == business_date
        and status in (None, r["status"])
        and book_id in (None, r["book_id"])
        and counterparty_id in (None, r["counterparty_id"])
        and (min_amount is None or (r["abs_diff_base"] or Decimal(0)) >= min_amount)
        and (min_age_days is None or (r["age_bd"] or 0) >= min_age_days)
    ]
    keep = (
        "business_date",
        "break_id",
        "recon_type",
        "break_type",
        "book_id",
        "counterparty_id",
        "security_id",
        "currency",
        "internal_qty",
        "external_qty",
        "diff_base",
        "abs_diff_base",
        "status",
        "age_bd",
        "rule_cause_hint",
        "predicted_cause",
        "predicted_cause_proba",
    )
    rows = sorted(
        ({k: r.get(k) for k in keep} for r in rows),
        key=lambda r: -(r["abs_diff_base"] or Decimal(0)),
    )
    return _result(caller, rows, base_currency="USD")


@traced("queries.get_loan")
def get_loan(caller: Caller, b: Backend, loan_id: str) -> dict[str, Any]:
    caller.require(FUND, "TSR-PCRD")  # every loan sits in the private credit book
    exposure = [
        r
        for r in b.scan("risk_mart.exposures_daily", security_id=loan_id)
        if r.get("asset_class") == "LOAN"
    ]
    events = [r for r in b.scan("credit.loan_events", loan_id=loan_id) if r.get("is_current", True)]
    resets = [r for r in b.scan("credit.rate_resets", loan_id=loan_id) if r.get("is_current", True)]
    if not (exposure or events or resets):
        raise NotFoundError(f"no loan {loan_id} in the credit book")
    latest = max(exposure, key=lambda r: r["business_date"]) if exposure else {}
    return {
        "loan_id": loan_id,
        "book_id": "TSR-PCRD",
        "latest_exposure": {
            k: jsonable(v)
            for k, v in latest.items()
            if k
            in (
                "business_date",
                "principal_outstanding",
                "undrawn_commitment",
                "market_value_base",
                "spread_duration",
                "currency",
            )
        },
        "events": [
            {
                k: jsonable(r.get(k))
                for k in (
                    "effective_date",
                    "event_type",
                    "amount",
                    "principal_before",
                    "principal_after",
                    "source_document_id",
                    "approved_by",
                )
            }
            for r in events
        ][:LIST_LIMIT],
        "rate_resets": [
            {
                k: jsonable(r.get(k))
                for k in (
                    "period_start",
                    "period_end",
                    "ref_rate",
                    "spread",
                    "floor",
                    "all_in_rate",
                    "computed_interest",
                )
            }
            for r in resets
        ][:LIST_LIMIT],
    }


__all__ = [
    "Caller",
    "NotEntitledError",
    "NotFoundError",
    "explain_pnl",
    "get_loan",
    "get_nav",
    "get_positions",
    "get_risk",
    "list_breaks",
    "run_stress_test",
]

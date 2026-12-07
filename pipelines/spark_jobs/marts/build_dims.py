"""Conformed dimensions of ops_mart (P12 step 2; star schema, blueprint §5.4).

    make dims

dim_date (2025–2027, US and India business days with the PREVIOUS business date), dim_book,
dim_fund, dim_share_class and dim_counterparty, from versioned reference config: the exchange
calendars, the engine config and the counterparty account map. Small and slowly changing, so
each run rebuilds them in full (idempotent: same config, same rows).
"""

from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml

REPO = Path(__file__).resolve().parents[3]
CALENDARS = REPO / "data" / "reference" / "calendars.csv"
ENGINE = REPO / "pipelines" / "spark_jobs" / "engines" / "config.yaml"
ACCOUNTS = REPO / "config" / "recon" / "counterparty_accounts.yaml"
START, END = date(2025, 1, 1), date(2027, 12, 31)
BOOKS = {  # book -> (strategy, base currency); reporting currency is the fund's (USD)
    "TSR-USLS": ("US long/short equity", "USD"),
    "TSR-INEQ": ("India equity", "INR"),
    "TSR-PCRD": ("Private credit", "USD"),
}
COUNTERPARTY_TYPES = {
    "PB-ALPHA": "PRIME_BROKER",
    "CUST-BHARAT": "CUSTODIAN",
    "AGENT-ONE": "AGENT_BANK",
}


def holidays(mic: str, path: Path = CALENDARS) -> set[date]:
    import csv

    with path.open(encoding="utf-8") as f:
        return {date.fromisoformat(r["date"]) for r in csv.DictReader(f) if r["mic"] == mic}


def dim_date(
    us: set[date], india: set[date], start: date = START, end: date = END
) -> list[dict[str, Any]]:
    rows, prev_us, prev_in = [], None, None
    d = start
    while d <= end:
        bus_us = d.weekday() < 5 and d not in us
        bus_in = d.weekday() < 5 and d not in india
        rows.append(
            {
                "date_key": d,
                "is_business_day_us": bus_us,
                "is_business_day_in": bus_in,
                "prev_business_date_us": prev_us,
                "prev_business_date_in": prev_in,
                "year": d.year,
                "quarter": (d.month - 1) // 3 + 1,
                "month": d.month,
                "is_month_end": (d + timedelta(days=1)).month != d.month,
            }
        )
        prev_us = d if bus_us else prev_us
        prev_in = d if bus_in else prev_in
        d += timedelta(days=1)
    return rows


def entities(engine: dict[str, Any], accounts: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    fund = engine["fund_id"]
    by_cpty: dict[str, set[str]] = {}
    for a in accounts["accounts"].values():
        by_cpty.setdefault(a["counterparty_id"], set()).add(a["book_id"])
    by_cpty.setdefault("AGENT-ONE", set()).add("TSR-PCRD")  # the agent bank of the loan book
    return {
        "dim_fund": [
            {
                "fund_id": fund,
                "fund_name": "Tessera Capital Master Fund",
                "base_currency": engine["base_currency"],
                "nav_calendar": engine["nav_calendar"],
            }
        ],
        "dim_book": [
            {
                "book_id": b,
                "fund_id": fund,
                "strategy": s,
                "base_currency": c,
                "reporting_currency": engine["base_currency"],
            }
            for b, (s, c) in BOOKS.items()
        ],
        "dim_share_class": [
            {
                "share_class_id": c["id"],
                "fund_id": fund,
                "mgmt_fee_rate": Decimal(c["mgmt_rate"]),
                "perf_fee_rate": Decimal(c["perf_rate"]),
            }
            for c in engine["share_classes"]
        ],
        "dim_counterparty": [
            {
                "counterparty_id": cp,
                "counterparty_type": COUNTERPARTY_TYPES.get(cp, "OTHER"),
                "book_id": next(iter(books)) if len(books) == 1 else None,
            }
            for cp, books in sorted(by_cpty.items())
        ],
    }


def all_dims() -> dict[str, list[dict[str, Any]]]:
    engine = yaml.safe_load(ENGINE.read_text(encoding="utf-8"))
    accounts = yaml.safe_load(ACCOUNTS.read_text(encoding="utf-8"))
    return {"dim_date": dim_date(holidays("XNYS"), holidays("XNSE"))} | entities(engine, accounts)


def main() -> None:  # pragma: no cover (needs Spark and the catalog)
    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    spark = build_session(Settings(), "build_dims")
    for name, rows in all_dims().items():
        target = f"tessera.ops_mart.{name}"
        schema = spark.table(target).schema
        spark.createDataFrame([tuple(r[f.name] for f in schema) for r in rows], schema).writeTo(
            target
        ).overwritePartitions()
        print(f"{target}: {len(rows)} rows")
    spark.stop()


if __name__ == "__main__":
    main()

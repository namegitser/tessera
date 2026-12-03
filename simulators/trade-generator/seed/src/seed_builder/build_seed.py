"""Seed builder command line (P01 step 13; deep dive §7 "Seed builder"). Run from the repo root:

    uv run python -m seed_builder.build_seed propose   # filings -> resolved -> review file
    # a person reviews data/seeds/review/proposals.csv (column `approved`)
    uv run python -m seed_builder.build_seed activate  # steward activation of approved rows
    uv run python -m tick_replayer.closes --start 2026-02-10 --end 2026-04-17
    uv run python -m seed_builder.build_seed scale     # seed CSVs: weights x seed-date closes
    uv run python -m seed_builder.build_seed loans     # TSR-PCRD opening loans (fictional)

Needs the security master running (make secmaster-run). The seed files are DVC-tracked, so the
generator never calls the security master: generation must not depend on a live service.
"""

import argparse
import csv
import json
import os
import time
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml
from tick_replayer.closes import nse_bhavcopy

from seed_builder.listing import apply_isin_changes, mic_for
from seed_builder.nport import NportHolding, parse_equities
from seed_builder.scale import seed_quantities
from seed_builder.sources import SecurityMaster, openfigi_composite_tickers, sec_get

CONFIG = Path("simulators/trade-generator/config/sim.yaml")
SEEDS = Path("data/seeds")
REVIEW = SEEDS / "review" / "proposals.csv"
RAW = Path("data/raw")
FIELDS = [
    "book_id",
    "isin",
    "name",
    "value_usd",
    "ticker",
    "primary_mic",
    "currency",
    "security_id",
    "status",
    "decision",
    "reason",
    "approved",
]


def propose(cfg: dict[str, Any], master: SecurityMaster) -> None:
    """Decide which filing holdings become seed securities, resolve them, write the review file."""
    seed_date = date.fromisoformat(cfg["seed_date"])
    with Path("data/reference/identifier_changes.csv").open(encoding="utf-8") as f:
        changes = {r["old_isin"]: r["new_isin"] for r in csv.DictReader(f)}
    rows: list[dict[str, str]] = []

    # India: ordinary shares (series EQ) that NSE traded on the seed date.
    bhavcopy = nse_bhavcopy(seed_date, RAW / "nse")
    if bhavcopy is None:
        raise SystemExit(f"no NSE bhavcopy for the seed date {seed_date}")
    for h in apply_isin_changes(parse_equities(_filing(cfg, "TSR-INEQ")), changes):
        row = _row("TSR-INEQ", h, "INR")
        if h.isin in bhavcopy:
            row |= {"ticker": bhavcopy[h.isin][0], "primary_mic": "XNSE", "decision": "INCLUDE"}
        else:
            reason = "not an NSE ordinary share (EQ) on the seed date"
            row |= {"decision": "EXCLUDE", "reason": reason}
        rows.append(row)

    # US: ticker from OpenFIGI's composite listing, primary exchange from the SEC ticker file.
    us = apply_isin_changes(parse_equities(_filing(cfg, "TSR-USLS")), changes)
    tickers = openfigi_composite_tickers([h.isin for h in us])
    exchanges = _sec_exchanges()
    for h in us:
        row = _row("TSR-USLS", h, "USD")
        ticker = tickers.get(h.isin)
        mic = mic_for(exchanges.get((ticker or "").replace("/", "-"), "")) if ticker else None
        if ticker and mic:
            row |= {"ticker": ticker, "primary_mic": mic, "decision": "INCLUDE"}
        else:
            reason = "no OpenFIGI US composite listing" if not ticker else "not NYSE/Nasdaq-listed"
            row |= {"ticker": ticker or "", "decision": "EXCLUDE", "reason": reason}
        rows.append(row)

    # Resolve every included ISIN as of the seed date (creates PENDING securities on first sight).
    for row in (r for r in rows if r["decision"] == "INCLUDE"):
        code, body = master.resolve(row["isin"], seed_date)
        if code in (200, 201):
            row |= {"security_id": body["security_id"], "status": body["status"], "approved": "yes"}
        else:
            reason = f"resolve failed: HTTP {code} {body.get('detail', '')}"
            row |= {"decision": "EXCLUDE", "reason": reason}
        if code == 201:
            time.sleep(3)  # each new security cost the service one OpenFIGI call (25 per minute)
    _write_review(rows)
    included = sum(r["decision"] == "INCLUDE" for r in rows)
    print(f"{included} included, {len(rows) - included} excluded -> {REVIEW}")
    print("Review it (column `approved`), then run `activate`.")


def activate(cfg: dict[str, Any], master: SecurityMaster) -> None:
    """Steward activation of approved rows (currency, primary MIC, ticker) as of the seed date."""
    seed_date = date.fromisoformat(cfg["seed_date"])
    rows = _read_review()
    for row in rows:
        if row["decision"] != "INCLUDE" or row["approved"] != "yes" or row["status"] == "ACTIVE":
            continue
        code, body = master.activate(
            row["security_id"], row["currency"], row["primary_mic"], row["ticker"], seed_date
        )
        if code == 200:
            row["status"] = body["status"]
        else:
            print(f"{row['isin']} {row['name']}: HTTP {code} {body.get('detail', '')}")
    _write_review(rows)
    print(f"{sum(r['status'] == 'ACTIVE' for r in rows)} ACTIVE")


def scale(cfg: dict[str, Any], master: SecurityMaster) -> None:
    """Seed CSVs: filing weights x book size / (seed-date close x lot), and the step 13 checks."""
    seed_date = date.fromisoformat(cfg["seed_date"])
    with Path("data/sim/closes.csv").open(encoding="utf-8") as f:
        closes = {
            r["security_id"]: Decimal(r["close"])
            for r in csv.DictReader(f)
            if r["business_date"] == seed_date.isoformat()
        }
    rows = _read_review()
    for book_id in ("TSR-USLS", "TSR-INEQ"):
        book = cfg["books"][book_id]
        chosen = [
            r
            for r in rows
            if r["book_id"] == book_id and r["approved"] == "yes" and r["status"] == "ACTIVE"
        ]
        missing = [r["name"] for r in chosen if r["security_id"] not in closes]
        if missing:
            raise SystemExit(f"{book_id}: no {seed_date} close for {missing}")
        units = {r["security_id"]: master.get(r["security_id"])["version"] for r in chosen}
        size = Decimal(book["size"])
        quantities = seed_quantities(
            values={r["security_id"]: Decimal(r["value_usd"]) for r in chosen},
            prices={r["security_id"]: closes[r["security_id"]] for r in chosen},
            lots={i: Decimal(v["lot_size"]) for i, v in units.items()},
            book_size=size,
        )
        by_id = {r["security_id"]: r for r in chosen}
        with Path(book["seed_file"]).open("w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(
                ["security_id", "isin", "ticker", "primary_mic", "currency", "quantity"]
                + ["seed_price", "lot_size", "tick_size"]
            )
            for security_id, quantity in sorted(quantities.items()):
                if quantity == 0:
                    continue  # weight too small for one lot at this price: not a position
                r, v = by_id[security_id], units[security_id]
                writer.writerow(
                    [security_id, r["isin"], r["ticker"], r["primary_mic"], r["currency"]]
                    + [quantity, closes[security_id], v["lot_size"], v["tick_size"]]
                )
        exposure = sum(q * closes[i] for i, q in quantities.items())
        one_lot_each = sum(Decimal(units[i]["lot_size"]) * closes[i] for i in quantities)
        longs = sum(q * closes[i] for i, q in quantities.items() if q > 0)
        print(
            f"{book_id}: {sum(q != 0 for q in quantities.values())} positions | net {exposure:,.2f}"
            f" of {size:,} {book['currency']} (gap {size - exposure:,.2f} < one lot each"
            f" {one_lot_each:,.2f}: {size - exposure < one_lot_each}) | long {longs:,.2f}"
        )


def loans(cfg: dict[str, Any]) -> None:
    """25 FICTIONAL floating-rate loans for TSR-PCRD (decision #9: no N-PORT source for a direct-
    lending book). A fixed pattern, not randomness: principals 2-6 m repeat five times = 100 m."""
    book = cfg["books"]["TSR-PCRD"]
    principals = ["2000000", "3000000", "4000000", "5000000", "6000000"]
    spreads = [450, 500, 525, 575, 600]
    with Path(book["seed_file"]).open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(
            ["loan_id", "borrower", "currency", "principal", "reference_rate", "spread_bp"]
            + ["maturity_date", "position_date"]
        )
        for n in range(25):
            writer.writerow(
                [f"LN-PCRD-{n + 1:03d}", f"Fictional Borrower {n + 1:02d} LLC", "USD"]
                + [principals[n % 5], "SOFR", spreads[(n // 5) % 5]]
                + [f"{2028 + n % 4}-06-30", cfg["seed_date"]]
            )
    total = sum(Decimal(principals[n % 5]) for n in range(25))
    print(f"TSR-PCRD: 25 loans, principal {total:,} {book['currency']} -> {book['seed_file']}")


def _filing(cfg: dict[str, Any], book_id: str) -> Path:
    """The book's N-PORT primary_doc.xml, downloaded once into data/raw/sec."""
    filing = cfg["books"][book_id]["filing"]
    path = RAW / "sec" / f"{filing['accession']}.xml"
    if not path.exists():
        folder = str(filing["accession"]).replace("-", "")
        url = f"https://www.sec.gov/Archives/edgar/data/{filing['cik']}/{folder}/primary_doc.xml"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(sec_get(url))
    return path


def _sec_exchanges() -> dict[str, str]:
    """Ticker -> primary exchange name ("NYSE", "Nasdaq", ...) from the SEC's ticker file."""
    path = RAW / "sec" / "company_tickers_exchange.json"
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(sec_get("https://www.sec.gov/files/company_tickers_exchange.json"))
    table = json.loads(path.read_text(encoding="utf-8"))
    return {row[2]: row[3] for row in table["data"] if row[3]}


def _row(book_id: str, h: NportHolding, currency: str) -> dict[str, str]:
    return dict.fromkeys(FIELDS, "") | {
        "book_id": book_id,
        "isin": h.isin,
        "name": h.name,
        "value_usd": str(h.value_usd),
        "currency": currency,
    }


def _read_review() -> list[dict[str, str]]:
    with REVIEW.open(encoding="utf-8") as f:
        return list(csv.DictReader(f))


def _write_review(rows: list[dict[str, str]]) -> None:
    REVIEW.parent.mkdir(parents=True, exist_ok=True)
    with REVIEW.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Build the trade generator's seed files")
    parser.add_argument("step", choices=["propose", "activate", "scale", "loans"])
    args = parser.parse_args()
    cfg = yaml.safe_load(CONFIG.read_text(encoding="utf-8"))
    master = SecurityMaster(os.environ.get("TESSERA_SECMASTER_URL", "http://localhost:8090"))
    match args.step:
        case "propose":
            propose(cfg, master)
        case "activate":
            activate(cfg, master)
        case "scale":
            scale(cfg, master)
        case "loans":
            loans(cfg)


if __name__ == "__main__":
    main()

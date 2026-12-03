"""Market holiday calendars as versioned reference data (P01 deep dive §7, "Settlement date").

    uv run python -m seed_builder.calendars --year 2026

Writes data/reference/calendars.csv (date,mic,name): weekdays on which each market is closed.
Source: the maintained `exchange_calendars` library (XNYS; XBOM for India, since NSE and BSE
share one holiday list). The file is reviewed in the pull request and cross-checked against real
evidence (days with no NSE bhavcopy, days with no Yahoo close) before the generator relies on it.
Phase 02 replaces it with `reference.calendars`.
"""

import argparse
import csv
from datetime import date, timedelta
from pathlib import Path

import exchange_calendars as xc  # type: ignore[import-untyped]  # no type stubs published

# Tessera MIC -> exchange_calendars code.
MARKETS = {"XNYS": "XNYS", "XNSE": "XBOM"}


def holidays(code: str, year: int) -> list[date]:
    """Weekdays of `year` that are not trading sessions of the calendar `code`."""
    # Built from December of the previous year: a calendar cannot start on a holiday (1 Jan).
    calendar = xc.get_calendar(code, start=f"{year - 1}-12-01", end=f"{year}-12-31")
    sessions = {d.date() for d in calendar.sessions_in_range(f"{year - 1}-12-01", f"{year}-12-31")}
    days = (date(year, 1, 1) + timedelta(days=n) for n in range(366))
    return [d for d in days if d.year == year and d.weekday() < 5 and d not in sessions]


def main() -> None:
    parser = argparse.ArgumentParser(description="Write data/reference/calendars.csv")
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--out", type=Path, default=Path("data/reference/calendars.csv"))
    args = parser.parse_args()
    rows = sorted((d, mic) for mic, code in MARKETS.items() for d in holidays(code, args.year))
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with args.out.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["date", "mic", "name"])
        for d, mic in rows:
            writer.writerow([d.isoformat(), mic, "exchange holiday"])
    print(f"wrote {len(rows)} holidays for {args.year} to {args.out}")


if __name__ == "__main__":
    main()

"""Real daily closes for the tick paths (blueprint §3.1): NSE bhavcopy (India), yfinance (US).

Usage (after the seed builder's `propose` step wrote the reviewed securities):
    uv run python -m tick_replayer.closes --start 2026-02-10 --end 2026-04-17

Writes data/sim/closes.csv: business_date, security_id, close, source. Closes are decimals on
the exchange's price grid: NSE's come straight from the CSV text; Yahoo's arrive as floats and
are rounded to cents once, on entry. Unadjusted prices only: a close is what actually traded.
"""

import argparse
import csv
import io
import math
import time
import zipfile
from collections.abc import Iterable
from datetime import date, timedelta
from decimal import ROUND_HALF_EVEN, Decimal
from pathlib import Path

import httpx
import yfinance as yf  # type: ignore[import-untyped]  # no type stubs published

NSE_URL = (
    "https://nsearchives.nseindia.com/content/cm/BhavCopy_NSE_CM_0_0_0_{day:%Y%m%d}_F_0000.csv.zip"
)
# A generic client name (no personal details); NSE wants a Referer from its own site.
_NSE_HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) tessera-research/0.1",
    "Referer": "https://www.nseindia.com/",
}


def parse_bhavcopy(zipped: bytes) -> dict[str, tuple[str, Decimal]]:
    """ISIN -> (NSE symbol, close) for ordinary shares (series EQ) in one day's bhavcopy zip."""
    with zipfile.ZipFile(io.BytesIO(zipped)) as archive, archive.open(archive.namelist()[0]) as f:
        rows = csv.DictReader(io.TextIOWrapper(f, "utf-8"))
        return {
            r["ISIN"]: (r["TckrSymb"], Decimal(r["ClsPric"])) for r in rows if r["SctySrs"] == "EQ"
        }


def nse_bhavcopy(day: date, cache: Path) -> dict[str, tuple[str, Decimal]] | None:
    """The day's EQ closes, downloaded once and cached; None if NSE published no file that day."""
    path = cache / f"nse_bhavcopy_{day:%Y%m%d}.zip"
    if not path.exists():
        response = httpx.get(NSE_URL.format(day=day), headers=_NSE_HEADERS, timeout=30)
        if response.status_code == 404:
            return None  # weekend or exchange holiday: no trading, no file
        response.raise_for_status()
        # A zip file starts with "PK"; an HTML page here means NSE blocked the request.
        if not response.content.startswith(b"PK"):
            raise RuntimeError(f"NSE returned no zip for {day} (blocked?); stop and check")
        cache.mkdir(parents=True, exist_ok=True)
        path.write_bytes(response.content)
        time.sleep(1)  # be polite: one file per second
    return parse_bhavcopy(path.read_bytes())


def yahoo_close(value: float) -> Decimal | None:
    """A Yahoo close (a float like 255.75999450683594) as cents; None for a missing value (NaN)."""
    if math.isnan(value):
        return None
    return Decimal(repr(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN)


def us_closes(symbols: Iterable[str], start: date, end: date) -> dict[tuple[date, str], Decimal]:
    """(day, symbol) -> unadjusted close from Yahoo Finance, for start..end inclusive."""
    closes: dict[tuple[date, str], Decimal] = {}
    for symbol in symbols:
        history = yf.Ticker(symbol).history(
            start=start.isoformat(),
            end=(end + timedelta(days=1)).isoformat(),  # Yahoo's end date is exclusive
            auto_adjust=False,  # the default adjusts for dividends/splits: prices that never traded
        )
        for stamp, value in history["Close"].items():
            close = yahoo_close(float(value))
            if close is not None:
                closes[(stamp.date(), symbol)] = close
        time.sleep(0.3)
    return closes


def _weekdays(start: date, end: date) -> list[date]:
    days = (start + timedelta(days=n) for n in range((end - start).days + 1))
    return [d for d in days if d.weekday() < 5]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--proposals", type=Path, default=Path("data/seeds/review/proposals.csv"))
    parser.add_argument("--out", type=Path, default=Path("data/sim/closes.csv"))
    parser.add_argument("--cache", type=Path, default=Path("data/raw/nse"))
    args = parser.parse_args()

    with args.proposals.open(encoding="utf-8") as f:
        securities = [r for r in csv.DictReader(f) if r["decision"] == "INCLUDE"]
    rows: list[tuple[date, str, Decimal, str]] = []

    india = {r["isin"]: r["security_id"] for r in securities if r["primary_mic"] == "XNSE"}
    for day in _weekdays(args.start, args.end):
        bhavcopy = nse_bhavcopy(day, args.cache)
        if bhavcopy is None:
            continue  # no trading that day
        for isin, security_id in india.items():
            if isin in bhavcopy:
                rows.append((day, security_id, bhavcopy[isin][1], "NSE"))

    # Yahoo writes class shares with a dash (BRK-B) where OpenFIGI uses a slash (BRK/B).
    us = {
        r["ticker"].replace("/", "-"): r["security_id"]
        for r in securities
        if r["primary_mic"] != "XNSE"
    }
    for (day, symbol), close in us_closes(sorted(us), args.start, args.end).items():
        rows.append((day, us[symbol], close, "YAHOO"))

    args.out.parent.mkdir(parents=True, exist_ok=True)
    with args.out.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["business_date", "security_id", "close", "source"])
        for day, security_id, close, source in sorted(rows):
            writer.writerow([day.isoformat(), security_id, str(close), source])
    print(f"wrote {len(rows)} closes for {len({r[1] for r in rows})} securities to {args.out}")


if __name__ == "__main__":
    main()

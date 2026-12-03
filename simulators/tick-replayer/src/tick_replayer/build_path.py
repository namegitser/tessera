"""Builds one business day's tick paths for every seed security (P01 step 14, deep dive §8).

    uv run python -m tick_replayer.build_path --date 2026-03-16

Reads the generator config, the seed files, data/sim/closes.csv and data/reference/calendars.csv;
writes data/sim/paths/<date>.csv.gz (security_id, ts in UTC, price). The file is byte-for-byte
reproducible: same seed, same closes, same numpy (pinned in uv.lock) -> same MD5.
"""

import argparse
import csv
import gzip
import hashlib
import io
import math
import statistics
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

import yaml

from tick_replayer.bridge import bridge_path

TICK_SECONDS = 5  # "every few seconds" (blueprint §3.1)
LOOKBACK = 20  # trailing daily log returns used for sigma
SIGMA_FLOOR = 0.005  # 0.5 % a day: a quiet stock still moves (design addition)


def sigma_from_closes(closes: list[Decimal]) -> float:
    """Sample standard deviation of daily log returns, floored at SIGMA_FLOOR.

    A statistical parameter for the simulation, not money: float is fine here.
    """
    returns = [math.log(float(b) / float(a)) for a, b in zip(closes, closes[1:], strict=False)]
    sigma = statistics.stdev(returns) if len(returns) >= 2 else 0.0
    return max(sigma, SIGMA_FLOOR)


def path_seed(master_seed: int, day: date, security_id: str) -> int:
    """A reproducible 64-bit seed for one security's path on one day (hash of all three)."""
    digest = hashlib.sha256(f"{master_seed}|{day.isoformat()}|{security_id}".encode()).digest()
    return int.from_bytes(digest[:8], "big")


def _holidays(path: Path) -> dict[str, set[date]]:
    by_mic: dict[str, set[date]] = {}
    with path.open(encoding="utf-8") as f:
        for row in csv.DictReader(f):
            by_mic.setdefault(row["mic"], set()).add(date.fromisoformat(row["date"]))
    return by_mic


def _previous_business_day(day: date, holidays: set[date]) -> date:
    day -= timedelta(days=1)
    while day.weekday() >= 5 or day in holidays:
        day -= timedelta(days=1)
    return day


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    config = Path("simulators/trade-generator/config/sim.yaml")
    parser.add_argument("--config", type=Path, default=config)
    parser.add_argument("--closes", type=Path, default=Path("data/sim/closes.csv"))
    parser.add_argument("--calendars", type=Path, default=Path("data/reference/calendars.csv"))
    parser.add_argument("--out-dir", type=Path, default=Path("data/sim/paths"))
    args = parser.parse_args()
    day: date = args.date

    cfg = yaml.safe_load(args.config.read_text(encoding="utf-8"))
    holidays = _holidays(args.calendars)
    closes: dict[str, dict[date, Decimal]] = {}
    with args.closes.open(encoding="utf-8") as f:
        for row in csv.DictReader(f):
            closes.setdefault(row["security_id"], {})[date.fromisoformat(row["business_date"])] = (
                Decimal(row["close"])
            )

    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(["security_id", "ts", "price"])
    count = 0
    for book_id in sorted(cfg["books"]):
        book = cfg["books"][book_id]
        if not book.get("trades", True):
            continue  # loans have no exchange prices
        mic_holidays = holidays.get(book["calendar"], set())
        if day.weekday() >= 5 or day in mic_holidays:
            continue  # market closed: no path
        session = book["session"]
        zone = ZoneInfo(session["zone"])
        open_at = datetime.combine(day, time.fromisoformat(session["open"]), zone)
        close_at = datetime.combine(day, time.fromisoformat(session["close"]), zone)
        n_steps = int((close_at - open_at).total_seconds()) // TICK_SECONDS
        previous = _previous_business_day(day, mic_holidays)
        with Path(book["seed_file"]).open(encoding="utf-8") as f:
            seeds = sorted(csv.DictReader(f), key=lambda r: r["security_id"])
        for seed in seeds:
            security_id = seed["security_id"]
            history = closes[security_id]
            window = [history[d] for d in sorted(history) if d <= previous][-(LOOKBACK + 1) :]
            path = bridge_path(
                prev_close=history[previous],
                close=history[day],
                sigma_daily=sigma_from_closes(window),
                n_steps=n_steps,
                tick_size=Decimal(seed["tick_size"]).normalize(),
                seed=path_seed(cfg["master_seed"], day, security_id),
            )
            for k, price in enumerate(path):
                stamp = (open_at + timedelta(seconds=k * TICK_SECONDS)).astimezone(ZoneInfo("UTC"))
                writer.writerow([security_id, stamp.strftime("%Y-%m-%dT%H:%M:%SZ"), str(price)])
            count += 1

    args.out_dir.mkdir(parents=True, exist_ok=True)
    out = args.out_dir / f"{day.isoformat()}.csv.gz"
    # mtime=0: gzip otherwise stamps the current time into its header and the MD5 would differ.
    with gzip.GzipFile(filename="", mode="wb", fileobj=out.open("wb"), mtime=0) as gz:
        gz.write(buffer.getvalue().encode("utf-8"))
    print(f"{count} paths -> {out}")


if __name__ == "__main__":
    main()

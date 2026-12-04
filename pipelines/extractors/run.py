"""Extract + land one source for one business date (the first half of `make ingest`).

    uv run python -m extractors.run --source fred.sofr --date 2026-03-16

Fetches the vendor's bytes and lands them verbatim in the `landing` bucket; prints the landing
key for the loader. It never parses and never touches Iceberg: the Spark loader owns the manifest.
"""

import argparse
import csv
import os
from datetime import UTC, date, datetime
from pathlib import Path

import httpx

from extractors import fred, yfinance_us
from extractors.common.http import TokenBucket, fetch
from extractors.common.landing import S3Store, land
from spark_jobs.common.contracts import SourceContract, load_source_contract
from tessera_core.settings import Settings

REPO = Path(__file__).resolve().parents[2]
GENERIC_AGENT = "tessera-research/0.1"  # no personal details; SEC gets the owner's own string


def _env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"set {name} in .env first")
    return value


def _symbols(contract: SourceContract) -> list[str]:
    with (REPO / contract.options["symbols_file"]).open(encoding="utf-8") as f:
        return sorted({row["ticker"] for row in csv.DictReader(f)})


def extract(contract: SourceContract, day: date) -> bytes | None:
    """The source's bytes for `day`, or None when the vendor has no file (e.g. a holiday)."""
    bucket = TokenBucket(2)
    if contract.format == "fred_json":
        with httpx.Client(headers={"User-Agent": GENERIC_AGENT}) as client:
            return fred.extract(
                contract, day, _env(contract.options["api_key_env"]), client, bucket
            )
    if contract.format == "csv_zip":  # NSE bhavcopy: needs a Referer from NSE's own site
        url = contract.options["url"].replace("{yyyymmdd}", day.strftime("%Y%m%d"))
        headers = {
            "User-Agent": f"Mozilla/5.0 {GENERIC_AGENT}",
            "Referer": contract.options["referer"],
        }
        with httpx.Client(headers=headers) as client:
            try:
                return fetch(client, url, {}, bucket)
            except httpx.HTTPStatusError as e:
                if e.response.status_code == 404:
                    return None  # no trading that day: nothing to land
                raise
    if contract.format == "sec_tickers_json":
        agent = _env(contract.options["user_agent_env"])
        with httpx.Client(headers={"User-Agent": agent}) as client:
            return fetch(client, contract.options["url"], {}, TokenBucket(10))
    if contract.source in ("yfinance.us_eod", "yfinance.actions"):
        frames = yfinance_us.history(_symbols(contract), day)
        if contract.source == "yfinance.us_eod":
            return yfinance_us.prices_csv(frames, day)
        return yfinance_us.actions_rows(frames, day)
    raise SystemExit(f"no extractor for {contract.source} ({contract.format})")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--source", required=True)
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args()

    contract = load_source_contract(REPO / "contracts" / "sources" / f"{args.source}.yaml")
    raw = extract(contract, args.date)
    if raw is None:
        print(f"{contract.source} {args.date}: no file from the vendor (holiday?), nothing landed")
        raise SystemExit(3)  # the loader is skipped by `make ingest`
    landed = land(
        S3Store(Settings()),
        raw,
        contract.source,
        args.date,
        contract.options["file_name"],
        datetime.now(UTC),
    )
    print(f"landed {landed.key} ({landed.size_bytes} bytes, sha256 {landed.checksum[:12]}...)")


if __name__ == "__main__":
    main()

"""FRED extractor (blueprint §3.1): one business date's observations of one series (JSON)."""

from datetime import date

import httpx

from extractors.common.http import TokenBucket, fetch
from spark_jobs.common.contracts import SourceContract


def extract(
    contract: SourceContract,
    business_date: date,
    api_key: str,
    client: httpx.Client,
    bucket: TokenBucket,
) -> bytes:
    """GET /fred/series/observations for exactly `business_date` (start = end = the date)."""
    params = {
        "series_id": contract.options["series_id"],
        "api_key": api_key,
        "file_type": "json",
        "observation_start": business_date.isoformat(),
        "observation_end": business_date.isoformat(),
    }
    return fetch(client, contract.options["url"], params, bucket)

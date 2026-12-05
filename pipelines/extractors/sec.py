"""SEC EDGAR extractors: the books' N-PORT seed filings and the day's 8-Ks (P02 step 10).

Like every extractor, these only fetch and land bytes. They read EDGAR's indexes to decide WHAT
to fetch, and record EDGAR's facts about each filing as metadata on the landed object.
SEC fair access: a User-Agent with a contact (the owner's, from .env) and at most 10 requests
per second; these use 5.
"""

import csv
import json
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import httpx
import yaml

from extractors.common.http import TokenBucket, fetch
from spark_jobs.common.contracts import SourceContract

REPO = Path(__file__).resolve().parents[2]
EIGHT_K_FORMS = ("8-K", "8-K/A")


@dataclass(frozen=True)
class LandingFile:
    """One file to land: its name under landing/<source>/<date>/, bytes, and EDGAR's facts."""

    file_name: str
    raw: bytes
    metadata: dict[str, str]


def _folder(accession: str) -> str:
    """EDGAR archive folders use the accession number without dashes."""
    return accession.replace("-", "")


# ---- pure parsing of EDGAR's indexes ------------------------------------------------------------


def parse_form_index(text: str, ciks: set[str]) -> list[tuple[str, str, str]]:
    """(form, cik, accession) for each 8-K / 8-K/A in a daily form index filed by one of `ciks`.

    Index lines: form type first; company name (may contain spaces); then CIK, date filed and
    the file name edgar/data/<cik>/<accession>.txt as the last three fields.
    """
    hits = []
    for line in text.splitlines():
        parts = line.split()
        if len(parts) < 5 or parts[0] not in EIGHT_K_FORMS:
            continue
        cik, file_name = parts[-3], parts[-1]
        if cik in ciks:
            hits.append((parts[0], cik, Path(file_name).stem))
    return hits


def filing_details(submissions: dict[str, Any], accession: str) -> tuple[str, str] | None:
    """(primary document, acceptance time as ISO UTC) of one filing from the submissions API."""
    recent = submissions["filings"]["recent"]
    for i, number in enumerate(recent["accessionNumber"]):
        if number == accession:
            accepted = datetime.fromisoformat(recent["acceptanceDateTime"][i])
            return recent["primaryDocument"][i], accepted.astimezone(UTC).isoformat()
    return None


# ---- fetching -----------------------------------------------------------------------------------


def nport_files(contract: SourceContract, client: httpx.Client) -> list[LandingFile]:
    """Each book's seed N-PORT primary_doc.xml (the filings are listed once, in sim.yaml)."""
    config = yaml.safe_load((REPO / contract.options["filings_file"]).read_text(encoding="utf-8"))
    bucket, files = TokenBucket(5), []
    for book in config["books"].values():
        filing = book.get("filing")
        if filing is None:
            continue  # e.g. the private-credit book has no N-PORT
        cik, accession = str(filing["cik"]), str(filing["accession"])
        url = contract.options["url"].format(cik=cik, accession_folder=_folder(accession))
        name = contract.options["file_name"].format(accession=accession)
        files.append(LandingFile(name, fetch(client, url, {}, bucket), {"cik": cik}))
    return files


def _universe_ciks(contract: SourceContract, client: httpx.Client, bucket: TokenBucket) -> set[str]:
    """CIKs of the US universe's tickers, from SEC's ticker list (BRK.B is BRK-B there)."""
    with (REPO / contract.options["symbols_file"]).open(encoding="utf-8") as f:
        tickers = {row["ticker"].replace(".", "-") for row in csv.DictReader(f)}
    listing = json.loads(fetch(client, contract.options["tickers_url"], {}, bucket))
    column = {name: i for i, name in enumerate(listing["fields"])}
    return {str(row[column["cik"]]) for row in listing["data"] if row[column["ticker"]] in tickers}


def eight_k_files(contract: SourceContract, day: date, client: httpx.Client) -> list[LandingFile]:
    """The primary document of every 8-K filed on `day` by an issuer in the US universe."""
    bucket = TokenBucket(5)
    ciks = _universe_ciks(contract, client, bucket)
    index_url = contract.options["index_url"].format(
        yyyy=day.year, q=(day.month - 1) // 3 + 1, yyyymmdd=day.strftime("%Y%m%d")
    )
    try:
        index = fetch(client, index_url, {}, bucket)
    except httpx.HTTPStatusError as e:
        if e.response.status_code in (403, 404):  # no index for a weekend or holiday
            return []
        raise
    files, submissions = [], {}
    for form, cik, accession in parse_form_index(index.decode("latin-1"), ciks):
        if cik not in submissions:  # one issuer may file several 8-Ks in a day
            url = contract.options["submissions_url"].format(cik10=f"{int(cik):010d}")
            submissions[cik] = json.loads(fetch(client, url, {}, bucket))
        details = filing_details(submissions[cik], accession)
        if details is None:
            print(f"skip {accession}: not in the submissions index of CIK {cik}")
            continue
        document, accepted_at = details
        url = contract.options["document_url"].format(
            cik=cik, accession_folder=_folder(accession), document=document
        )
        metadata = {
            "cik": cik,
            "form-type": form,
            "accepted-at": accepted_at,
            "primary-document": document,
        }
        name = contract.options["file_name"].format(accession=accession)
        files.append(LandingFile(name, fetch(client, url, {}, bucket), metadata))
    return files

"""SEC 8-K primary documents -> bronze.filings, the HTML and its text (P02 step 10).

    make filings DATE=2026-03-16      # lands the day's 8-Ks for the US universe, then loads them

Each landed document is one file in the manifest and one row in bronze. The facts about the
filing (cik, form type, acceptance time) were taken from EDGAR's own index by the extractor and
stored as metadata on the landed object; the document itself is landed byte for byte.
"""

import re
from datetime import date, datetime
from pathlib import Path

from pyspark.sql import SparkSession
from selectolax.lexbor import LexborHTMLParser

from extractors.common.landing import checksum
from spark_jobs.common.contracts import SourceContract
from spark_jobs.ingest.load_bronze import LandedFile, LoadResult, load_file, rows_frame

# Not text a reader sees: code, styling, and hidden blocks (inline XBRL puts its machine-readable
# header in a display:none div).
HIDDEN = 'script, style, noscript, [style*="display:none"], [style*="display: none"]'


def filing_text(html: str) -> str | None:
    """The visible text of the document body, one line per block, spaces collapsed; None if the
    document has no visible text (the load then fails its required-columns check)."""
    tree = LexborHTMLParser(html)
    for node in tree.css(HIDDEN):
        node.decompose()
    body = tree.body
    raw = body.text(separator="\n") if body is not None else ""
    lines = (re.sub(r"\s+", " ", line).strip() for line in raw.splitlines())
    text = "\n".join(line for line in lines if line)
    return text or None


def load_filing(
    spark: SparkSession,
    contract: SourceContract,
    raw: bytes,
    landing_key: str,
    meta: dict[str, str],
    business_date: date,
    received_at: datetime,
    job_run_id: str,
) -> LoadResult:
    """Load one landed 8-K document through the shared manifest flow."""
    # EDGAR documents are ASCII or UTF-8 in practice; an odd byte becomes U+FFFD here, while the
    # landing object keeps the exact bytes.
    html = raw.decode("utf-8", errors="replace")
    row: dict[str, str | None] = {
        "cik": meta.get("cik"),
        "accession_no": Path(landing_key).stem,  # landing/sec.8k/<date>/<accession>.htm
        "form_type": meta.get("form-type"),
        "filed_at": meta.get("accepted-at"),
        "primary_document": meta.get("primary-document"),
        "raw_html": html,
        "text": filing_text(html),
    }
    landed = LandedFile(landing_key, checksum(raw), len(raw), business_date, received_at)
    return load_file(
        spark, contract, landed, lambda: rows_frame(spark, contract, [row]), job_run_id
    )


def main() -> None:
    """Load every 8-K landed for --date (the second half of `make filings`)."""
    import argparse
    import uuid
    from datetime import UTC

    from extractors.common.landing import S3Store, landing_key
    from spark_jobs.common.contracts import load_source_contract
    from spark_jobs.common.spark_session import build_session
    from spark_jobs.ingest.load_bronze import _record_run
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description="Load landed 8-K filings into bronze")
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args()

    settings, store = Settings(), S3Store(Settings())
    repo = Path(__file__).resolve().parents[3]
    contract = load_source_contract(repo / "contracts" / "sources" / "sec.8k.yaml")
    spark = build_session(settings, "filings_loader")
    spark.sparkContext.setLogLevel("WARN")
    run_id, started = str(uuid.uuid4()), datetime.now(UTC)
    status = "SUCCESS"
    for key in store.list(landing_key(contract.source, args.date, "")):
        raw, meta = store.get(key)  # an 8-K document is small (tens of KB)
        received_at = datetime.fromisoformat(meta["received-at"])
        result = load_filing(spark, contract, raw, key, meta, args.date, received_at, run_id)
        status = "FAILED" if result.status == "FAILED" else status
        print(f"{key}: {result.status} rows={result.row_count}")
    _record_run(spark, run_id, "filings_loader", args.date, started, status)


if __name__ == "__main__":
    main()

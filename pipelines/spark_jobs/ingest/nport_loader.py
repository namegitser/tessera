"""SEC N-PORT primary_doc.xml -> bronze.nport_holdings (P02 step 10; phase doc §4 "SEC N-PORT").

    make nport        # lands each book's seed filing (sim.yaml), then loads it

A large filing never sits in memory whole, in either form:
- the XML is read with lxml's iterparse: each <invstOrSec> is handled when its end tag arrives,
  then cleared and detached from the tree, so the parsed tree stays a few elements deep;
- the rows go to a temporary Parquet file in batches of BATCH rows, and Spark reads that file.
Then the shared manifest flow (load_bronze.load_file) does the insert-only MERGE and checks.
"""

import hashlib
import shutil
import tempfile
from collections.abc import Iterator
from datetime import date, datetime
from itertools import islice
from pathlib import Path

import pyarrow as pa  # type: ignore[import-untyped]  # no official stubs
import pyarrow.parquet as pq  # type: ignore[import-untyped]
from lxml import etree
from pyspark.sql import DataFrame, SparkSession

from spark_jobs.common.contracts import SourceContract
from spark_jobs.ingest.load_bronze import LandedFile, LoadResult, load_file

NS = "{http://www.sec.gov/edgar/nport}"  # every element of a primary_doc.xml is in it
BATCH = 10_000  # rows per Parquet write: memory is bounded by this, not by the filing size
HEADER = {  # bronze column -> genInfo child
    "filer_cik": "regCik",
    "series_id": "seriesId",
    "series_name": "seriesName",
    "report_date": "repPdDate",
}
HOLDING = {  # bronze column -> invstOrSec child (text)
    "name": "name",
    "lei": "lei",
    "title": "title",
    "cusip": "cusip",
    "balance": "balance",
    "units": "units",
    "val_usd": "valUSD",
    "pct_val": "pctVal",
    "payoff_profile": "payoffProfile",
    "inv_country": "invCountry",
}


def _text(element: etree._Element, child: str) -> str | None:
    """The child's text exactly as filed (stripped of layout whitespace), or None if absent."""
    found = element.findtext(f"{NS}{child}")
    return None if found is None else found.strip()


def _either(element: etree._Element, child: str, conditional: str, attribute: str) -> str | None:
    """N-PORT gives some fields as a plain child, or (when "other") as an attribute of a
    *Conditional element, e.g. <assetConditional assetCat="OTH" desc="Swap"/>."""
    plain = _text(element, child)
    if plain is not None:
        return plain
    alt = element.find(f"{NS}{conditional}")
    return None if alt is None else alt.get(attribute)


def stream_holdings(path: Path, accession: str) -> Iterator[dict[str, str | None]]:
    """One dict per <invstOrSec>, in file order, with the genInfo header on every row.

    Raises ValueError on malformed XML (the manifest then records the file as FAILED).
    """
    header: dict[str, str | None] = dict.fromkeys(HEADER)
    events = etree.iterparse(
        str(path),
        events=("end",),
        tag=(f"{NS}genInfo", f"{NS}invstOrSec"),
        resolve_entities=False,  # no XML entity expansion (billion laughs, XXE)
        no_network=True,
    )
    try:
        for _event, element in events:
            if element.tag == f"{NS}genInfo":
                header = {col: _text(element, child) for col, child in HEADER.items()}
            else:
                isin = element.find(f"{NS}identifiers/{NS}isin")
                yield {
                    "accession_no": accession,
                    **header,
                    **{col: _text(element, child) for col, child in HOLDING.items()},
                    "isin": None if isin is None else isin.get("value"),
                    "cur_cd": _either(element, "curCd", "currencyConditional", "curCd"),
                    "asset_cat": _either(element, "assetCat", "assetConditional", "assetCat"),
                    "issuer_cat": _either(element, "issuerCat", "issuerConditional", "issuerCat"),
                }
            # Free what was just read: clear the element, then drop the (now empty) siblings
            # before it, which the parent would otherwise keep, one per holding.
            element.clear(keep_tail=False)
            while element.getprevious() is not None:
                del element.getparent()[0]
    except etree.XMLSyntaxError as e:
        raise ValueError(f"malformed N-PORT XML: {e}") from e


def write_parquet(rows: Iterator[dict[str, str | None]], path: Path, columns: list[str]) -> int:
    """Stream rows into one Parquet file, BATCH rows at a time; returns the row count."""
    schema = pa.schema([(c, pa.string()) for c in columns])
    written = 0
    with pq.ParquetWriter(path, schema) as writer:
        while batch := list(islice(rows, BATCH)):
            writer.write_table(pa.Table.from_pylist(batch, schema=schema))
            written += len(batch)
    return written


def load_nport(
    spark: SparkSession,
    contract: SourceContract,
    xml_path: Path,
    landing_key: str,
    business_date: date,
    received_at: datetime,
    job_run_id: str,
) -> LoadResult:
    """Load one landed N-PORT file (on local disk) through the manifest flow."""
    accession = Path(landing_key).stem  # landing/sec.nport/<date>/<accession>.xml
    staging = Path(tempfile.mkdtemp(prefix="nport-"))

    def parse() -> DataFrame:
        parquet = staging / "holdings.parquet"
        write_parquet(stream_holdings(xml_path, accession), parquet, list(contract.columns))
        # Lazy: Spark reads the file when load_file's MERGE runs, so the staging directory is
        # removed only after load_file returns (the finally below).
        return spark.read.parquet(str(parquet))

    landed = LandedFile(
        landing_key, _file_checksum(xml_path), xml_path.stat().st_size, business_date, received_at
    )
    try:
        return load_file(spark, contract, landed, parse, job_run_id)
    finally:
        shutil.rmtree(staging)


def _file_checksum(path: Path) -> str:
    """sha256 of a file read in 1 MiB chunks: the same value as landing.checksum(bytes), without
    holding the bytes in memory."""
    digest = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(1 << 20):
            digest.update(chunk)
    return digest.hexdigest()


def main() -> None:
    """Load every N-PORT file landed for --date (the second half of `make nport`)."""
    import argparse
    import uuid
    from datetime import UTC

    from extractors.common.landing import S3Store, landing_key
    from spark_jobs.common.contracts import load_source_contract
    from spark_jobs.common.spark_session import build_session
    from spark_jobs.ingest.load_bronze import _record_run
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description="Load landed N-PORT filings into bronze")
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args()

    settings, store = Settings(), S3Store(Settings())
    repo = Path(__file__).resolve().parents[3]
    contract = load_source_contract(repo / "contracts" / "sources" / "sec.nport.yaml")
    spark = build_session(settings, "nport_loader")
    spark.sparkContext.setLogLevel("WARN")
    run_id, started = str(uuid.uuid4()), datetime.now(UTC)
    status = "SUCCESS"
    for key in store.list(landing_key(contract.source, args.date, "")):
        with tempfile.TemporaryDirectory(prefix="nport-xml-") as tmp:
            local = Path(tmp) / Path(key).name
            meta = store.download(key, local)  # streamed to disk, never whole in memory
            received_at = datetime.fromisoformat(meta["received-at"])
            result = load_nport(spark, contract, local, key, args.date, received_at, run_id)
        status = "FAILED" if result.status == "FAILED" else status
        print(f"{key}: {result.status} rows={result.row_count}")
    _record_run(spark, run_id, "nport_loader", args.date, started, status)


if __name__ == "__main__":
    main()

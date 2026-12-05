"""Spec for the SEC loaders: N-PORT holdings and 8-K filings (P02 step 10). Written first.

Fixtures are built here (no network, no DVC data). The real filings are loaded on the stack
(session log, "How to verify").
"""

from datetime import UTC, date, datetime
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from extractors.sec import filing_details, parse_form_index
from spark_jobs.common.contracts import load_source_contract
from spark_jobs.ingest.filings_loader import filing_text, load_filing
from spark_jobs.ingest.nport_loader import load_nport, stream_holdings
from tests_paths import SOURCES

ACCESSION = "0000910472-26-003561"
REPORT_DATE = date(2025, 12, 31)
KNOWN = datetime(2026, 3, 17, 0, 30, tzinfo=UTC)


# ---- N-PORT -------------------------------------------------------------------------------------


def _holding(name: str, value: str, asset: str = "<assetCat>EC</assetCat>") -> str:
    return f"""
      <invstOrSec>
        <name>{name}</name><lei>LEI{name}</lei><title>{name} </title><cusip>002824100</cusip>
        <identifiers><isin value="US{name}0001"/></identifiers>
        <balance>310437.00000000</balance><units>NS</units><curCd>USD</curCd>
        <valUSD>{value}</valUSD><pctVal>1.658986925471</pctVal>
        <payoffProfile>{"Short" if value.startswith("-") else "Long"}</payoffProfile>
        {asset}<issuerCat>CORP</issuerCat><invCountry>US</invCountry>
      </invstOrSec>"""


def _nport(*holdings: str) -> str:
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<edgarSubmission xmlns="http://www.sec.gov/edgar/nport">
  <formData>
    <genInfo>
      <regName>Diamond Hill Funds</regName><regCik>0001032423</regCik>
      <seriesName>DIAMOND HILL LONG SHORT FUND</seriesName><seriesId>S000003156</seriesId>
      <repPdEnd>2025-12-31</repPdEnd><repPdDate>2025-12-31</repPdDate>
    </genInfo>
    <invstOrSecs>{"".join(holdings)}
    </invstOrSecs>
  </formData>
</edgarSubmission>
"""


def _file(tmp_path: Path, text: str) -> Path:
    path = tmp_path / f"{ACCESSION}.xml"
    path.write_text(text, encoding="utf-8")
    return path


def test_holdings_are_exact_text_with_the_filing_header(tmp_path: Path) -> None:
    path = _file(tmp_path, _nport(_holding("ABT", "38894651.73000000"), _holding("WDFC", "-5.10")))

    rows = list(stream_holdings(path, ACCESSION))

    assert [r["name"] for r in rows] == ["ABT", "WDFC"]
    assert rows[0]["val_usd"] == "38894651.73000000"  # exact text, no float, no rounding
    assert rows[1]["val_usd"] == "-5.10" and rows[1]["payoff_profile"] == "Short"
    assert rows[1]["isin"] == "USWDFC0001" and rows[1]["asset_cat"] == "EC"
    header = {k: rows[1][k] for k in ("accession_no", "filer_cik", "series_id", "report_date")}
    assert header == {
        "accession_no": ACCESSION,
        "filer_cik": "0001032423",
        "series_id": "S000003156",
        "report_date": "2025-12-31",
    }


def test_conditional_category_is_read_from_its_attribute(tmp_path: Path) -> None:
    other = '<assetConditional assetCat="OTH" desc="Swap"/>'
    path = _file(tmp_path, _nport(_holding("SWP", "1.00", asset=other)))

    (row,) = stream_holdings(path, ACCESSION)

    assert row["asset_cat"] == "OTH"


def test_the_parser_streams_rather_than_reading_the_whole_file(tmp_path: Path) -> None:
    # Cut the file off mid-way: a whole-document parser fails before returning anything; a
    # streaming parser hands over the first holding before it reaches the broken end.
    whole = _nport(_holding("ABT", "1.00"), _holding("WDFC", "2.00"))
    path = _file(tmp_path, whole[: whole.index("<name>WDFC")])

    holdings = stream_holdings(path, ACCESSION)

    assert next(holdings)["name"] == "ABT"
    with pytest.raises(ValueError, match="XML"):
        next(holdings)


def test_nport_loads_once_per_file(spark: SparkSession, tables: list[str], tmp_path: Path) -> None:
    contract = load_source_contract(SOURCES / "sec.nport.yaml")
    path = _file(tmp_path, _nport(*[_holding(f"N{i:03d}", f"{i}.00") for i in range(25)]))
    key = f"landing/sec.nport/{REPORT_DATE}/{ACCESSION}.xml"

    first = load_nport(spark, contract, path, key, REPORT_DATE, KNOWN, "run-1")
    again = load_nport(spark, contract, path, key, REPORT_DATE, KNOWN, "run-2")

    assert (first.status, first.row_count) == ("VALIDATED", 25)
    assert again.status == "SKIPPED_DUPLICATE"
    assert spark.table("tessera.bronze.nport_holdings").count() == 25


def test_malformed_nport_fails_in_the_manifest(
    spark: SparkSession, tables: list[str], tmp_path: Path
) -> None:
    contract = load_source_contract(SOURCES / "sec.nport.yaml")
    path = _file(tmp_path, _nport(_holding("ABT", "1.00"))[:-40])  # truncated download
    key = f"landing/sec.nport/{REPORT_DATE}/{ACCESSION}.xml"

    result = load_nport(spark, contract, path, key, REPORT_DATE, KNOWN, "run-1")

    assert result.status == "FAILED"
    assert spark.table("tessera.bronze.nport_holdings").count() == 0  # nothing half-loaded
    error = spark.table("tessera.meta.ingestion_manifest").where("status = 'FAILED'").first()
    assert error is not None and "parse error" in error.error


# ---- 8-K ----------------------------------------------------------------------------------------

EIGHT_K = """<html><head><title>8-K</title><style>p {color: red}</style></head><body>
<div style="display:none"><ix:header><ix:hidden>dei:EntityCentralIndexKey 0000320193
</ix:hidden></ix:header></div>
<script>var tracking = 1;</script>
<p>Item 5.02   Departure of Directors.</p>
<p>On March 16, 2026, the Board appointed a new director.</p>
</body></html>"""
META = {
    "cik": "320193",
    "form-type": "8-K",
    "accepted-at": "2026-03-16T20:05:12+00:00",
    "primary-document": "aapl-20260316.htm",
}


def test_filing_text_is_the_visible_text_only() -> None:
    text = filing_text(EIGHT_K)

    assert text == (  # body only: no <title>, no hidden XBRL header, spaces collapsed
        "Item 5.02 Departure of Directors.\nOn March 16, 2026, the Board appointed a new director."
    )


def test_filing_text_of_an_empty_document_is_none() -> None:
    assert filing_text("<html><body>  <script>x()</script> </body></html>") is None


def test_8k_loads_html_and_text(spark: SparkSession, tables: list[str]) -> None:
    contract = load_source_contract(SOURCES / "sec.8k.yaml")
    key = "landing/sec.8k/2026-03-16/0000320193-26-000010.htm"

    result = load_filing(
        spark, contract, EIGHT_K.encode(), key, META, date(2026, 3, 16), KNOWN, "run-1"
    )

    row = spark.table("tessera.bronze.filings").collect()[0]
    assert result.status == "VALIDATED"
    assert (row.cik, row.accession_no, row.form_type) == ("320193", "0000320193-26-000010", "8-K")
    assert row.filed_at == "2026-03-16T20:05:12+00:00"
    assert row.raw_html == EIGHT_K and "appointed a new director" in row.text


def test_an_8k_without_text_fails(spark: SparkSession, tables: list[str]) -> None:
    contract = load_source_contract(SOURCES / "sec.8k.yaml")
    key = "landing/sec.8k/2026-03-16/0000320193-26-000011.htm"

    result = load_filing(
        spark, contract, b"<html><body></body></html>", key, META, date(2026, 3, 16), KNOWN, "r"
    )

    assert result.status == "FAILED"


# ---- EDGAR index parsing (pure) -----------------------------------------------------------------

FORM_INDEX = """Description:           Daily Index of EDGAR Dissemination Feed by Form Type
Last Data Received:    March 16, 2026

Form Type   Company Name                                                  CIK         Date Filed  File Name
---------------------------------------------------------------------------------------------------------------------------------------------
10-K        SOME CO                                                       1111111     20260316    edgar/data/1111111/0001111111-26-000001.txt
8-K         Apple Inc.                                                    320193      20260316    edgar/data/320193/0000320193-26-000010.txt
8-K/A       Abbott Laboratories                                           1800        20260316    edgar/data/1800/0001104659-26-031337.txt
8-K         NOT OURS INC                                                  9999999     20260316    edgar/data/9999999/0009999999-26-000002.txt
"""  # noqa: E501 (EDGAR's fixed-width layout, kept as published)


def test_form_index_keeps_our_8ks_and_amendments() -> None:
    hits = parse_form_index(FORM_INDEX, {"320193", "1800", "1111111"})

    assert hits == [
        ("8-K", "320193", "0000320193-26-000010"),
        ("8-K/A", "1800", "0001104659-26-031337"),
    ]


def test_filing_details_from_submissions() -> None:
    submissions = {
        "filings": {
            "recent": {
                "accessionNumber": ["0000320193-26-000009", "0000320193-26-000010"],
                "form": ["4", "8-K"],
                "primaryDocument": ["xslF345X05/wk-form4.xml", "aapl-20260316.htm"],
                "acceptanceDateTime": ["2026-03-13T21:00:00.000Z", "2026-03-16T20:05:12.000Z"],
            }
        }
    }

    details = filing_details(submissions, "0000320193-26-000010")

    assert details == ("aapl-20260316.htm", "2026-03-16T20:05:12+00:00")
    assert filing_details(submissions, "0000320193-26-999999") is None

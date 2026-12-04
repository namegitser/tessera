"""Spec for the step-5 sources (P02 step 5; deep dive §4). Written first."""

import io
import json
import zipfile
from datetime import UTC, date, datetime

import pandas as pd
from pyspark.sql import SparkSession

from extractors.yfinance_us import actions_rows, prices_csv
from spark_jobs.common.contracts import load_source_contract
from spark_jobs.ingest.load_bronze import load_landed_file
from tests_paths import SOURCES

DAY = date(2026, 3, 16)
RECEIVED = datetime(2026, 3, 17, 0, 30, tzinfo=UTC)


def _load(spark: SparkSession, source: str, raw: bytes):  # type: ignore[no-untyped-def]
    contract = load_source_contract(SOURCES / f"{source}.yaml")
    return load_landed_file(
        spark, contract, raw, f"landing/{source}/2026-03-16/f", DAY, RECEIVED, "run-1"
    )


def _frame(
    rows: list[tuple[str, float, float, float, float, float, float, float, float]],
) -> pd.DataFrame:
    """Shaped like yfinance Ticker.history(auto_adjust=False, actions=True)."""
    index = pd.DatetimeIndex([pd.Timestamp(r[0], tz="America/New_York") for r in rows], name="Date")
    cols = ["Open", "High", "Low", "Close", "Adj Close", "Volume", "Dividends", "Stock Splits"]
    return pd.DataFrame([r[1:] for r in rows], index=index, columns=cols)


FRAMES = {
    "AAPL": _frame(
        [
            ("2026-03-13", 251.0, 252.5, 249.1, 250.11999511718750, 249.48, 4.1e7, 0.0, 0.0),
            ("2026-03-16", 250.5, 254.0, 250.2, 252.82000732421875, 252.17, 3.9e7, 0.26, 0.0),
        ]
    ),
    "NVDA": _frame([("2026-03-16", 120.0, 121.0, 119.0, 120.5, 120.5, 2.0e8, 0.0, 2.0)]),
}


def test_prices_csv_keeps_only_the_business_date_as_text() -> None:
    text = prices_csv(FRAMES, DAY).decode()
    lines = text.strip().splitlines()
    assert lines[0] == "symbol,date,open,high,low,close,adj_close,volume"
    assert len(lines) == 3  # AAPL 16th + NVDA 16th; AAPL's 13th is not today's row
    assert "AAPL,2026-03-16,250.5,254.0,250.2,252.82000732421875," in text  # the float as returned


def test_actions_are_this_dates_splits_and_dividends() -> None:
    text = actions_rows(FRAMES, DAY).decode().strip().splitlines()
    assert text == [
        "symbol,action_type,ex_date,value",
        "AAPL,DIVIDEND,2026-03-16,0.26",
        "NVDA,SPLIT,2026-03-16,2.0",
    ]


def test_us_prices_load_as_strings(spark: SparkSession, tables: list[str]) -> None:
    result = _load(spark, "yfinance.us_eod", prices_csv(FRAMES, DAY))
    assert result.status == "VALIDATED" and result.row_count == 2
    row = spark.table("tessera.bronze.vendor_prices_us").where("symbol = 'AAPL'").collect()[0]
    assert row.close == "252.82000732421875"


def test_a_changed_csv_layout_fails_loudly(spark: SparkSession, tables: list[str]) -> None:
    renamed = b"symbol,date,open,high,low,last,adj_close,volume\nAAPL,2026-03-16,1,1,1,1,1,1\n"
    result = _load(spark, "yfinance.us_eod", renamed)  # vendor renamed close -> last
    assert result.status == "FAILED"
    assert spark.table("tessera.bronze.vendor_prices_us").count() == 0  # nothing half-loaded
    error = spark.table("tessera.meta.ingestion_manifest").collect()[0].error
    assert "'close'" in error  # the manifest says WHICH column went missing


def test_nse_bhavcopy_zip_keeps_every_published_column(
    spark: SparkSession, tables: list[str]
) -> None:
    contract = load_source_contract(SOURCES / "nse.bhavcopy.yaml")
    header = ",".join(contract.columns)
    row = dict.fromkeys(contract.columns, "")
    row |= {
        "TradDt": "2026-03-16",
        "ISIN": "INE237A01036",
        "TckrSymb": "KOTAKBANK",
        "SctySrs": "EQ",
        "ClsPric": "366.85",
        "FinInstrmNm": "KOTAK MAHINDRA BANK LTD",
    }
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as z:
        z.writestr(
            "BhavCopy_NSE_CM_0_0_0_20260316_F_0000.csv",
            header + "\n" + ",".join(row.values()) + "\n",
        )

    result = _load(spark, "nse.bhavcopy", buffer.getvalue())

    assert result.status == "VALIDATED" and result.row_count == 1
    got = spark.table("tessera.bronze.vendor_prices_in").collect()[0]
    assert (got.ISIN, got.ClsPric, got.SctySrs) == ("INE237A01036", "366.85", "EQ")
    assert (
        len(
            [
                c
                for c in spark.table("tessera.bronze.vendor_prices_in").columns
                if not c.startswith("_")
            ]
        )
        == 34
    )


def test_sec_tickers_json_loads_with_cik_as_text(spark: SparkSession, tables: list[str]) -> None:
    raw = json.dumps(
        {
            "fields": ["cik", "name", "ticker", "exchange"],
            "data": [
                [320193, "Apple Inc.", "AAPL", "Nasdaq"],
                [1800, "ABBOTT LABORATORIES", "ABT", "NYSE"],
            ],
        }
    ).encode()
    result = _load(spark, "sec.company_tickers", raw)
    assert result.status == "VALIDATED" and result.row_count == 2
    got = {r.ticker: r.cik for r in spark.table("tessera.bronze.vendor_reference").collect()}
    assert got == {"AAPL": "320193", "ABT": "1800"}


def test_a_quiet_day_without_corporate_actions_is_valid(
    spark: SparkSession, tables: list[str]
) -> None:
    result = _load(spark, "yfinance.actions", b"symbol,action_type,ex_date,value\n")
    assert result.status == "VALIDATED" and result.row_count == 0  # no actions is normal


def test_an_empty_rates_file_still_fails(spark: SparkSession, tables: list[str]) -> None:
    result = _load(spark, "fred.sofr", b'{"observations": []}')
    assert result.status == "FAILED"  # rates must arrive every business day

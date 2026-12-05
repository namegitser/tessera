"""Spec for silver reference and market data (P02 steps 6-8; deep dive §6-§7). Written first."""

import io
import json
import zipfile
from datetime import UTC, date, datetime
from decimal import Decimal

from pyspark.sql import SparkSession

from spark_jobs.common.contracts import load_source_contract
from spark_jobs.conform.market import (
    conform_corporate_actions,
    conform_fx_rates,
    conform_interest_rates,
    conform_prices,
)
from spark_jobs.conform.securities import conform_securities
from spark_jobs.ingest.load_bronze import load_landed_file
from tests_paths import SOURCES

DAY = date(2026, 3, 16)
KNOWN = datetime(2026, 3, 17, 0, 30, tzinfo=UTC)
AAPL = "00000000-0000-5000-8000-0000000000a1"
KOTAK = "00000000-0000-5000-8000-0000000000b1"


# ---- helpers ------------------------------------------------------------------------------------


def _land(spark: SparkSession, source: str, raw: bytes, known: datetime = KNOWN) -> None:
    """Put a vendor file into bronze through the real session-1 loader."""
    contract = load_source_contract(SOURCES / f"{source}.yaml")
    key = f"landing/{source}/{DAY}/{known.timestamp()}"
    load_landed_file(spark, contract, raw, key, DAY, known, "run-1")


def _xref(spark: SparkSession) -> None:
    rows = [
        ("TICKER", "AAPL", "XNAS", AAPL, date(2026, 3, 13), None, "MANUAL"),
        ("ISIN", "US0378331005", "", AAPL, date(2026, 3, 13), None, "OPENFIGI"),
        ("ISIN", "INE237A01036", "", KOTAK, date(2026, 3, 13), None, "OPENFIGI"),
        ("TICKER", "KOTAKBANK", "XNSE", KOTAK, date(2026, 3, 13), None, "MANUAL"),
    ]
    spark.createDataFrame(rows, spark.table("tessera.reference.security_xref").schema).writeTo(
        "tessera.reference.security_xref"
    ).append()


def _nse(close: str) -> bytes:
    contract = load_source_contract(SOURCES / "nse.bhavcopy.yaml")
    row = dict.fromkeys(contract.columns, "")
    row |= {
        "TradDt": "2026-03-16",
        "ISIN": "INE237A01036",
        "TckrSymb": "KOTAKBANK",
        "SctySrs": "EQ",
        "ClsPric": close,
    }
    other = dict(row) | {"ISIN": "INE000000000", "TckrSymb": "NOTOURS", "ClsPric": "10.00"}
    body = (
        ",".join(contract.columns) + "\n" + ",".join(row.values()) + "\n" + ",".join(other.values())
    )
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as z:
        z.writestr("bhavcopy.csv", body + "\n")
    return buffer.getvalue()


def _us(close: str) -> bytes:
    header = "symbol,date,open,high,low,close,adj_close,volume"
    return f"{header}\nAAPL,2026-03-16,1,1,1,{close},1,1\n".encode()


def _fred(series: str, value: str) -> bytes:
    return json.dumps({"observations": [{"date": "2026-03-16", "value": value}]}).encode()


def _prices(spark: SparkSession) -> dict[tuple[str, str], tuple[Decimal, bool]]:
    rows = spark.table("tessera.market.prices_eod").collect()
    return {
        (r.security_id, r.source + ("" if r.is_current else ":old")): (r.close_price, r.is_current)
        for r in rows
    }


# ---- securities (SCD2) --------------------------------------------------------------------------


def _snapshot(spark: SparkSession, ticker: str, effective: date):  # type: ignore[no-untyped-def]
    row = [
        (
            AAPL,
            ticker,
            "XNAS",
            "US0378331005",
            None,
            None,
            "APPLE INC",
            "USD",
            "Equity",
            None,
            "US",
            "ACTIVE",
            effective,
        )
    ]
    cols = (
        "security_id string, ticker string, exchange string, isin string, cusip string, "
        "figi string, "
        "name string, currency string, asset_class string, sector string, country string, "
        "status string, effective_date date"
    )
    return spark.createDataFrame(row, cols)


def test_scd2_ticker_change_creates_new_version(spark: SparkSession, tables: list[str]) -> None:
    xref = spark.table("tessera.reference.security_xref").limit(0)
    conform_securities(spark, _snapshot(spark, "AAPL", date(2026, 3, 13)), xref)
    opened, closed = conform_securities(spark, _snapshot(spark, "AAPL2", date(2026, 3, 18)), xref)

    rows = {r.ticker: r for r in spark.table("tessera.reference.securities").collect()}
    assert (opened, closed) == (1, 1)
    assert rows["AAPL"].is_current is False and rows["AAPL"].valid_to == date(2026, 3, 18)
    assert rows["AAPL2"].is_current is True and rows["AAPL2"].valid_from == date(2026, 3, 18)
    assert rows["AAPL2"].valid_to is None


def test_scd2_rerun_adds_nothing(spark: SparkSession, tables: list[str]) -> None:
    xref = spark.table("tessera.reference.security_xref").limit(0)
    conform_securities(spark, _snapshot(spark, "AAPL", date(2026, 3, 13)), xref)
    again = conform_securities(spark, _snapshot(spark, "AAPL", date(2026, 3, 13)), xref)

    assert again == (0, 0)
    assert spark.table("tessera.reference.securities").count() == 1


# ---- prices ----------------------------------------


def test_prices_cast_to_decimal_exact(spark: SparkSession, tables: list[str]) -> None:
    _xref(spark)
    _land(spark, "nse.bhavcopy", _nse("366.85"))
    _land(spark, "yfinance.us_eod", _us("252.82000732421875"))  # Yahoo's float noise

    result = conform_prices(spark, DAY)

    prices = _prices(spark)
    assert prices[(KOTAK, "nse.bhavcopy")][0] == Decimal("366.8500000000")  # exact from the text
    assert prices[(AAPL, "yfinance.us_eod")][0] == Decimal("252.8200000000")  # once to cents
    assert (
        result.inserted == 2 and result.rejected == 0
    )  # NOTOURS is not an error: not our security


def test_unparseable_or_non_positive_prices_are_rejected_and_counted(
    spark: SparkSession, tables: list[str]
) -> None:
    _xref(spark)
    _land(spark, "nse.bhavcopy", _nse("0.00"))
    _land(spark, "yfinance.us_eod", _us("n/a"))

    result = conform_prices(spark, DAY)

    assert result.rejected == 2 and result.inserted == 0
    dq = spark.table("tessera.meta.dq_results").collect()
    assert any(r.status == "FAIL" and r.unexpected_count == 2 for r in dq)


def test_a_vendor_correction_creates_a_new_known_version(
    spark: SparkSession, tables: list[str]
) -> None:
    _xref(spark)
    _land(spark, "nse.bhavcopy", _nse("366.85"))
    conform_prices(spark, DAY)
    _land(
        spark, "nse.bhavcopy", _nse("366.95"), known=datetime(2026, 3, 17, 9, 0, tzinfo=UTC)
    )  # re-sent

    result = conform_prices(spark, DAY)

    prices = _prices(spark)
    assert (result.inserted, result.closed) == (1, 1)
    assert prices[(KOTAK, "nse.bhavcopy")] == (Decimal("366.9500000000"), True)
    assert prices[(KOTAK, "nse.bhavcopy:old")] == (
        Decimal("366.8500000000"),
        False,
    )  # kept, not overwritten


# ---- FX, rates, corporate actions ----------------------------------------


def test_fx_stored_as_quoted(spark: SparkSession, tables: list[str]) -> None:
    _land(spark, "fred.usdinr", _fred("DEXINUS", "92.42"))

    conform_fx_rates(spark, DAY)

    row = spark.table("tessera.market.fx_rates").collect()[0]
    assert (row.base_ccy, row.quote_ccy, row.rate) == ("USD", "INR", Decimal("92.4200000000"))
    assert row.fixing == "SIMULATED_4PM"


def test_fred_dot_is_no_observation_not_a_rate(spark: SparkSession, tables: list[str]) -> None:
    _land(spark, "fred.usdinr", _fred("DEXINUS", "."))

    result = conform_fx_rates(spark, DAY)

    assert spark.table("tessera.market.fx_rates").count() == 0 and result.inserted == 0


def test_sofr_stored_as_a_fraction(spark: SparkSession, tables: list[str]) -> None:
    _land(spark, "fred.sofr", _fred("SOFR", "3.70"))

    conform_interest_rates(spark, DAY)

    row = spark.table("tessera.market.interest_rates").collect()[0]
    assert (row.rate_name, row.rate) == ("SOFR", Decimal("0.0370000000"))


def test_splits_are_exact_ratios_and_dividends_cash(spark: SparkSession, tables: list[str]) -> None:
    _xref(spark)
    _land(
        spark,
        "yfinance.actions",
        b"symbol,action_type,ex_date,value\nAAPL,SPLIT,2026-03-16,2.0\nAAPL,DIVIDEND,2026-03-16,0.26\n",
    )

    conform_corporate_actions(spark, DAY)

    rows = {r.action_type: r for r in spark.table("tessera.market.corporate_actions").collect()}
    assert (rows["SPLIT"].ratio_num, rows["SPLIT"].ratio_den) == (Decimal("2"), Decimal("1"))
    assert (
        rows["DIVIDEND"].cash_amount == Decimal("0.2600000000")
        and rows["DIVIDEND"].currency == "USD"
    )
    assert len({r.ca_id for r in rows.values()}) == 2


def test_reverse_split_ratio(spark: SparkSession, tables: list[str]) -> None:
    _xref(spark)
    _land(
        spark, "yfinance.actions", b"symbol,action_type,ex_date,value\nAAPL,SPLIT,2026-03-16,0.1\n"
    )

    conform_corporate_actions(spark, DAY)

    row = spark.table("tessera.market.corporate_actions").collect()[0]
    assert (row.ratio_num, row.ratio_den) == (Decimal("1"), Decimal("10"))  # 1-for-10


def test_conforms_are_idempotent(spark: SparkSession, tables: list[str]) -> None:
    _xref(spark)
    _land(spark, "nse.bhavcopy", _nse("366.85"))
    _land(spark, "fred.usdinr", _fred("DEXINUS", "92.42"))
    _land(spark, "fred.sofr", _fred("SOFR", "3.70"))
    _land(
        spark,
        "yfinance.actions",
        b"symbol,action_type,ex_date,value\nAAPL,DIVIDEND,2026-03-16,0.26\n",
    )
    jobs = (conform_prices, conform_fx_rates, conform_interest_rates, conform_corporate_actions)
    for job in jobs:
        job(spark, DAY)

    again = [job(spark, DAY) for job in jobs]

    assert all((r.inserted, r.closed) == (0, 0) for r in again)

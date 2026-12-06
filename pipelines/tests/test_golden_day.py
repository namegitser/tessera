"""The golden-day test (P03 step 19; deep dive §12; blueprint §13.2). make golden

Runs the real engine chain on tests/golden/2026-03-16 (DVC-tracked) and asserts the outputs equal
the owner's HAND-COMPUTED expected values to the cent. Skipped until those files exist: the expected
values must come from the spreadsheet, never from this code (to-do-byyou.md).

Layout (P03 §12, formats = the table contracts):
  inputs/engine_config.yaml           share classes, loans, rate resets, opening NAV, ...
  inputs/tables/<table>.csv           opening state and market data, one CSV per table, header =
                                      contract column names (e.g. accounting.tax_lots.csv,
                                      market.prices_eod.csv, market.fx_rates.csv, ...)
  inputs/trade_events.jsonl           trade events (Avro-style JSON) with "_received_at"; they go
                                      through the real path: wire format -> bronze -> conform
  expected/<table>.csv                e.g. accounting.nav.csv, accounting.positions_eod.csv,
                                      accounting.pnl_attribution.csv: only the columns to assert
"""

import csv
import json
import os
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import DateType, DecimalType, IntegerType, TimestampType

from tests_paths import REPO
from trade_events import Topic

GOLDEN = REPO / "tests" / "golden" / "2026-03-16"
DAY = date(2026, 3, 16)
pytestmark = pytest.mark.skipif(
    not (GOLDEN / "expected").exists(),
    reason="golden expected values not provided yet (owner computes them by hand: to-do-byyou.md)",
)


def _cast(value: str, data_type: Any) -> Any:
    """CSV text -> the column's type. Money and quantities: Decimal from the text, never float."""
    if value == "":
        return None
    if isinstance(data_type, DecimalType):
        return Decimal(value)
    if isinstance(data_type, DateType):
        return date.fromisoformat(value)
    if isinstance(data_type, TimestampType):
        return datetime.fromisoformat(value).astimezone(UTC)
    if isinstance(data_type, IntegerType):
        return int(value)
    if data_type.simpleString() == "boolean":
        return value.lower() == "true"
    return value


def load_tables(spark: SparkSession, folder: Path) -> None:
    for path in sorted(folder.glob("*.csv")):
        table = f"tessera.{path.stem}"
        schema = spark.table(table).schema
        with path.open(encoding="utf-8", newline="") as f:
            rows = [
                tuple(_cast(r.get(fld.name, ""), fld.dataType) for fld in schema.fields)
                for r in csv.DictReader(f)
            ]
        spark.createDataFrame(rows, schema).writeTo(table).append()


def load_trades(spark: SparkSession, path: Path, k: datetime) -> None:
    from spark_jobs.conform.trades import conform_trades

    topic = Topic(spark)
    for line in path.read_text(encoding="utf-8").splitlines():
        event = json.loads(line)
        received = datetime.fromisoformat(event.pop("_received_at")).astimezone(UTC)
        for key in ("quantity", "price", "commission", "fees"):
            event[key] = Decimal(event[key])
        for key in ("trade_date", "settle_date"):
            event[key] = date.fromisoformat(event[key])
        event["event_time"] = datetime.fromisoformat(event["event_time"]).astimezone(UTC)
        topic.send(event, received)
    topic.sink()
    conform_trades(spark, k)


def _normal(value: Any) -> str:
    return str(value.normalize()) if isinstance(value, Decimal) else str(value)


def test_golden_day_matches_the_hand_calculation(spark: SparkSession, tables: list[str]) -> None:
    from spark_jobs.engines.run_engines import STEPS
    from tessera_core.knowledge import cutoff

    os.environ["TESSERA_ENGINE_CONFIG"] = str(GOLDEN / "inputs" / "engine_config.yaml")
    try:
        k = cutoff(DAY)
        load_tables(spark, GOLDEN / "inputs" / "tables")
        load_trades(spark, GOLDEN / "inputs" / "trade_events.jsonl", k)
        for step in STEPS.values():
            step(spark, DAY, k)
    finally:
        os.environ.pop("TESSERA_ENGINE_CONFIG", None)

    for expected_file in sorted((GOLDEN / "expected").glob("*.csv")):
        with expected_file.open(encoding="utf-8", newline="") as f:
            expected = list(csv.DictReader(f))
        columns = list(expected[0])
        actual = spark.table(f"tessera.{expected_file.stem}").where(f"business_date = DATE '{DAY}'")
        got = {tuple(_normal(r[c]) for c in columns) for r in actual.select(*columns).collect()}
        want = {
            tuple(_normal(Decimal(v)) if _is_number(v) else v for v in row.values())
            for row in expected
        }
        assert got == want, f"{expected_file.name}: engine output differs from the hand calculation"


def _is_number(text: str) -> bool:
    try:
        Decimal(text)
    except ArithmeticError:
        return False
    return True

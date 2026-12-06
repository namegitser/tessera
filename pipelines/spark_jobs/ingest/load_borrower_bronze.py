"""Borrower financials workbooks -> bronze.borrower_financials, one row per cell (P05 step 9).

    make borrower-bronze Q=2026Q1      # lands data/sim/borrower/2026Q1/*.xlsx, then loads them

Blueprint §3.1: an object drop, quarterly. Bronze keeps every non-empty CELL as text plus its
openpyxl type and number format, so a layout change never breaks landing. The structure check
(contracts/files/borrower_financials.v1.yaml) finds every required field by its LABEL; a missing
label or an empty value cell is FAILED, never read as zero. A file that is not a workbook at all
is REJECTED_SCHEMA. Values are read with data_only=True: a formula cell without a cached value
reads as None, which this check catches (the openpyxl formula trap, deep dive §4).
"""

import io
import zipfile
from datetime import date
from pathlib import Path
from typing import Any

import yaml
from openpyxl import load_workbook
from openpyxl.utils.exceptions import InvalidFileException
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from spark_jobs.ingest.file_bronze import Checked, load_checked_file
from spark_jobs.ingest.load_bronze import LandedFile, LoadResult

SOURCE = "borrower_financials"
TABLE = "tessera.bronze.borrower_financials"
CONTRACT: dict[str, Any] = yaml.safe_load(
    (
        Path(__file__).resolve().parents[3] / "contracts" / "files" / "borrower_financials.v1.yaml"
    ).read_text(encoding="utf-8")
)
SCHEMA = StructType(
    [
        StructField("sheet", StringType(), False),
        StructField("cell_ref", StringType(), False),
        StructField("row_idx", IntegerType(), False),
        StructField("col_idx", IntegerType(), False),
        StructField("raw_value", StringType(), False),
        StructField("data_type", StringType(), False),
        StructField("number_format", StringType(), True),
    ]
)
Cell = tuple[str, str, int, int, str, str, str | None]  # SCHEMA order


def workbook_cells(raw: bytes) -> list[Cell]:
    """Every non-empty cell, its value as text (str() of what openpyxl read)."""
    wb = load_workbook(io.BytesIO(raw), data_only=True, read_only=False)
    cells: list[Cell] = []
    for ws in wb.worksheets:
        for row in ws.iter_rows():
            for c in row:
                if c.value is not None:
                    cells.append(
                        (
                            ws.title,
                            c.coordinate,
                            c.row,
                            c.column,
                            str(c.value),
                            c.data_type,
                            c.number_format,
                        )
                    )
    return cells


def labelled_cells(
    cells: list[Cell], contract: dict[str, Any]
) -> tuple[dict[str, Cell], list[str]]:
    """Field -> its value cell, found by label; and the problems (missing label or value)."""
    by_pos = {(c[0], c[2], c[3]): c for c in cells}
    label_col, value_col = int(contract["label_column"]), int(contract["value_column"])
    found: dict[str, Cell] = {}
    problems = []
    for sheet, fields in contract["fields"].items():
        for name, spec in fields.items():
            rows = [
                c[2]
                for c in cells
                if c[0] == sheet and c[3] == label_col and c[4].strip() == spec["label"]
            ]
            value = by_pos.get((sheet, rows[0], value_col)) if rows else None
            if value is not None and value[5] == "n":
                found[name] = value
            elif spec["required"]:
                why = "label not found" if not rows else "value is empty or not a number"
                problems.append(f"{sheet}!{spec['label']}: {why}")
    return found, problems


def check_workbook(raw: bytes, contract: dict[str, Any]) -> Checked:
    try:
        cells = workbook_cells(raw)
    except (zipfile.BadZipFile, InvalidFileException, KeyError, OSError) as e:
        return Checked("REJECTED_SCHEMA", None, f"not a readable workbook: {e!r}")
    _, problems = labelled_cells(cells, contract)
    return Checked("FAILED" if problems else "VALIDATED", list(cells), "; ".join(problems) or None)


def load_workbook_file(
    spark: SparkSession, raw: bytes, landed: LandedFile, job_run_id: str
) -> LoadResult:
    return load_checked_file(
        spark,
        SOURCE,
        TABLE,
        SCHEMA,
        ("sheet", "cell_ref"),
        landed,
        int(CONTRACT["version"]),
        lambda: check_workbook(raw, CONTRACT),
        job_run_id,
    )


def quarter_end(quarter: str) -> date:
    """'2026Q1' -> 2026-03-31."""
    year, q = int(quarter[:4]), int(quarter[-1])
    return {
        1: date(year, 3, 31),
        2: date(year, 6, 30),
        3: date(year, 9, 30),
        4: date(year, 12, 31),
    }[q]


def main() -> None:
    import argparse
    import uuid
    from datetime import UTC, datetime

    from extractors.common.landing import S3Store, land
    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description="Land and load one quarter's borrower workbooks")
    parser.add_argument("--quarter", required=True, help="e.g. 2026Q1")
    parser.add_argument("--folder", type=Path, help="default data/sim/borrower/<quarter>")
    args = parser.parse_args()
    folder = (
        args.folder
        or Path(__file__).resolve().parents[3] / "data" / "sim" / "borrower" / args.quarter
    )
    period_end, settings = quarter_end(args.quarter), Settings()
    spark = build_session(settings, "borrower_bronze")
    spark.sparkContext.setLogLevel("WARN")
    store, run_id = S3Store(settings), str(uuid.uuid4())
    counts: dict[str, int] = {}
    for path in sorted(folder.glob("BORROWER_*.xlsx")):
        raw = path.read_bytes()
        landed = land(store, raw, SOURCE, period_end, path.name, datetime.now(UTC))
        result = load_workbook_file(
            spark,
            raw,
            LandedFile(
                landed.key, landed.checksum, landed.size_bytes, period_end, landed.received_at
            ),
            run_id,
        )
        counts[result.status] = counts.get(result.status, 0) + 1
    print(f"{args.quarter}: {counts}")


if __name__ == "__main__":
    main()

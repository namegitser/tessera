"""P05 step 8: marker -> download -> checksum -> landing + manifest, idempotent; delivery status."""

import hashlib
import io
import json
from datetime import UTC, date, datetime
from zoneinfo import ZoneInfo

import pytest
from pyspark.sql import SparkSession

from spark_jobs.ingest.sftp_fetch import (
    EXPECTED,
    delivery_status,
    fetch_delivery,
    register_delivery,
)

D = date(2026, 3, 16)
FILES = {
    "PB_ALPHA_POS_20260316.csv": (
        b"account_id,as_of_date\nPBA-TSR-USLS,2026-03-16\nPBA-TSR-USLS,2026-03-16\n"
    ),
    "PB_ALPHA_CASH_20260316.csv": b"account_id,record_type\nPBA-TSR-USLS,BAL\n",
    "PB_ALPHA_TXN_20260316.csv": b"account_id,broker_ref\n",
}


def _marker(files: dict[str, bytes]) -> bytes:
    entries = [
        {"name": n, "sha256": hashlib.sha256(b).hexdigest(), "rows": b.count(b"\n") - 1}
        for n, b in files.items()
    ]
    return json.dumps(
        {"counterparty": "PB-ALPHA", "business_date": "2026-03-16", "files": entries}
    ).encode()


class FakeSftp:
    def __init__(self, files: dict[str, bytes]) -> None:
        self.files = files

    def listdir(self, path: str = ".") -> list[str]:
        return [n.split("/", 1)[1] for n in self.files if n.startswith(path + "/")]

    def open(self, path: str, mode: str = "r") -> io.BytesIO:
        return io.BytesIO(self.files[path])


class FakeStore:
    def __init__(self) -> None:
        self.puts: dict[str, bytes] = {}

    def put(self, key: str, data: bytes, metadata: dict[str, str]) -> None:
        self.puts[key] = data

    def get(self, key: str) -> tuple[bytes, dict[str, str]]:
        return self.puts[key], {}


def _server(files: dict[str, bytes], marker: bytes | None = None) -> FakeSftp:
    content = {f"pb_alpha/{n}": b for n, b in files.items()}
    content["pb_alpha/PB_ALPHA_20260316.done"] = marker if marker is not None else _marker(files)
    return FakeSftp(content)


def test_no_marker_means_no_delivery_yet() -> None:
    server = FakeSftp({f"pb_alpha/{n}": b for n, b in FILES.items()})
    assert fetch_delivery(server, "pb_alpha", "PB_ALPHA_20260316.done") is None


def test_intact_delivery_has_no_problems() -> None:
    delivery = fetch_delivery(_server(FILES), "pb_alpha", "PB_ALPHA_20260316.done")
    assert delivery is not None
    assert [f.name for f in delivery.files] == list(FILES)
    assert all(f.problem is None for f in delivery.files)


def test_checksum_and_row_count_mismatches_are_problems() -> None:
    tampered = dict(FILES) | {"PB_ALPHA_CASH_20260316.csv": b"account_id,record_type\nX,BAL\n"}
    delivery = fetch_delivery(
        _server(tampered, _marker(FILES)), "pb_alpha", "PB_ALPHA_20260316.done"
    )
    assert delivery is not None
    problems = {f.name: f.problem for f in delivery.files}
    assert problems["PB_ALPHA_CASH_20260316.csv"] is not None
    assert "sha256" in problems["PB_ALPHA_CASH_20260316.csv"]
    assert problems["PB_ALPHA_POS_20260316.csv"] is None


def test_fetching_twice_registers_four_manifest_rows(
    spark: SparkSession, tables: list[str]
) -> None:
    store, at = FakeStore(), datetime(2026, 3, 16, 22, 5, tzinfo=UTC)
    for run in ("run-1", "run-2"):
        delivery = fetch_delivery(_server(FILES), "pb_alpha", "PB_ALPHA_20260316.done")
        assert delivery is not None
        register_delivery(spark, store, "pb_alpha", D, delivery, at, run)
    manifest = spark.table("tessera.meta.ingestion_manifest").where(
        "business_date = '2026-03-16' AND source = 'pb_alpha'"
    )
    assert manifest.count() == 4  # three files + the marker, after both runs
    assert {r.status for r in manifest.collect()} == {"RECEIVED"}
    assert len(store.puts) == 4


def test_a_tampered_file_is_quarantined(spark: SparkSession, tables: list[str]) -> None:
    tampered = dict(FILES) | {"PB_ALPHA_CASH_20260316.csv": b"account_id,record_type\nX,BAL\n"}
    delivery = fetch_delivery(
        _server(tampered, _marker(FILES)), "pb_alpha", "PB_ALPHA_20260316.done"
    )
    assert delivery is not None
    statuses = register_delivery(
        spark, FakeStore(), "pb_alpha", D, delivery, datetime(2026, 3, 16, 22, tzinfo=UTC), "r"
    )
    assert statuses["PB_ALPHA_CASH_20260316.csv"] == "QUARANTINED"
    assert statuses["PB_ALPHA_POS_20260316.csv"] == "RECEIVED"


NY = ZoneInfo("America/New_York")


@pytest.mark.parametrize(
    ("marker_at", "now", "expected"),
    [
        (None, datetime(2026, 3, 16, 20, 0, tzinfo=NY), "NOT_DUE"),
        (None, datetime(2026, 3, 16, 21, 0, tzinfo=NY), "MISSING"),
        (
            datetime(2026, 3, 16, 20, 59, tzinfo=NY),
            datetime(2026, 3, 16, 22, 0, tzinfo=NY),
            "ON_TIME",
        ),
        (
            datetime(2026, 3, 16, 21, 0, tzinfo=NY),
            datetime(2026, 3, 16, 22, 0, tzinfo=NY),
            "ON_TIME",
        ),
        (datetime(2026, 3, 16, 21, 1, tzinfo=NY), datetime(2026, 3, 16, 22, 0, tzinfo=NY), "LATE"),
    ],
)
def test_delivery_status_against_the_local_cutoff(
    marker_at: datetime | None, now: datetime, expected: str
) -> None:
    assert delivery_status(EXPECTED["pb_alpha"], D, marker_at, now) == expected


@pytest.mark.parametrize(
    "marker", [b"not json", b'{"files": ["PB_ALPHA_POS_20260316.csv"]}', b"{}"]
)
def test_a_malformed_marker_is_a_problem_not_a_crash(marker: bytes) -> None:
    delivery = fetch_delivery(_server(FILES, marker), "pb_alpha", "PB_ALPHA_20260316.done")
    assert delivery is not None
    assert delivery.marker_problem is not None and delivery.files == []

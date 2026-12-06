"""Fetch counterparty deliveries from SFTP into landing + manifest (P05 step 8; deep dive §5).

    make sftp-fetch SOURCE=pb_alpha D=2026-03-16     # as tessera_ingest (read-only mounts)
    make check-deliveries D=2026-03-16               # MISSING / LATE against the cut-offs

A delivery exists only once its .done marker does (the sender uploads it LAST). Then:
  1. read the marker, download every file it lists, recompute SHA-256 and the row count;
  2. a file whose bytes are already in meta.ingestion_manifest is skipped (blueprint §4.5):
     polling and re-runs land and register nothing new;
  3. otherwise land the exact bytes and register the file RECEIVED, or QUARANTINED when its
     checksum or row count disagrees with the marker (an incident is raised; nothing is parsed).
The marker is landed and registered too: its received_at is when the delivery counted as arrived.
Received_at is the fetch time, so the poller must run often (Phase 06: an SFTPSensor).
"""

import json
from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from pathlib import Path
from typing import Any, Protocol
from zoneinfo import ZoneInfo

import yaml
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from extractors.common.landing import ObjectStore, checksum, ingest_id, land
from spark_jobs.ingest.load_bronze import (
    _MANIFEST_SCHEMA,
    MANIFEST,
    LandedFile,
    LoadResult,
    _merge_manifest,
)

REPO = Path(__file__).resolve().parents[3]
EXPECTED: dict[str, dict[str, Any]] = yaml.safe_load(
    (REPO / "contracts" / "files" / "expected_deliveries.yaml").read_text(encoding="utf-8")
)["counterparties"]


class Sftp(Protocol):
    """What fetch needs from paramiko's SFTPClient (a fake in specs). Positional-only, so any
    client whose parameters are named differently still fits."""

    def listdir(self, path: str = ".", /) -> list[str]: ...

    def open(self, path: str, mode: str = "r", /) -> AbstractContextManager[Any]: ...


@dataclass(frozen=True)
class FetchedFile:
    name: str
    raw: bytes
    problem: str | None  # None = matches the marker


@dataclass(frozen=True)
class Delivery:
    marker_name: str
    marker_raw: bytes
    files: list[FetchedFile]
    marker_problem: str | None = None  # unreadable marker: registered QUARANTINED, nothing else


def marker_name(source: str, business_date: date) -> str:
    return str(EXPECTED[source]["marker"]).format(yyyymmdd=business_date.strftime("%Y%m%d"))


def data_rows(name: str, raw: bytes) -> int:
    """Rows as the marker counts them: lines, minus the header line for a CSV."""
    return raw.count(b"\n") - (1 if name.endswith(".csv") else 0)


def fetch_delivery(sftp: Sftp, remote_dir: str, marker: str) -> Delivery | None:
    """Download the delivery named by `marker`, or None if the marker is not there yet."""
    if marker not in sftp.listdir(remote_dir):
        return None
    with sftp.open(f"{remote_dir}/{marker}", "rb") as f:
        marker_raw = f.read()
    try:
        entries = json.loads(marker_raw)["files"]
        if not all(isinstance(e, dict) and {"name", "sha256", "rows"} <= e.keys() for e in entries):
            raise ValueError("every marker entry needs name, sha256 and rows")
    except (ValueError, KeyError, TypeError) as e:  # JSONDecodeError is a ValueError
        return Delivery(marker, marker_raw, [], f"malformed marker: {e!r}")
    present = set(sftp.listdir(remote_dir))
    files = []
    for entry in entries:
        name = entry["name"]
        if name not in present:
            files.append(FetchedFile(name, b"", "listed in the marker but not delivered"))
            continue
        with sftp.open(f"{remote_dir}/{name}", "rb") as f:
            raw = f.read()
        problem = None
        if checksum(raw) != entry["sha256"]:
            problem = f"sha256 {checksum(raw)[:12]}... != marker {entry['sha256'][:12]}..."
        elif data_rows(name, raw) != int(entry["rows"]):
            problem = f"rows {data_rows(name, raw)} != marker {entry['rows']}"
        files.append(FetchedFile(name, raw, problem))
    return Delivery(marker, marker_raw, files)


def register_delivery(
    spark: SparkSession,
    store: ObjectStore,
    source: str,
    business_date: date,
    delivery: Delivery,
    received_at: datetime,
    job_run_id: str,
) -> dict[str, str]:
    """Land and register each file and the marker once; returns file name -> manifest status."""
    statuses: dict[str, str] = {}
    entries = [(f.name, f.raw, f.problem) for f in delivery.files]
    entries.append((delivery.marker_name, delivery.marker_raw, delivery.marker_problem))
    for name, raw, problem in entries:
        file_id = ingest_id(source, checksum(raw))
        known = spark.table(MANIFEST).where(col("ingest_id") == file_id).select("status").collect()
        if known:  # these exact bytes are already registered: land and write nothing
            statuses[name] = known[0].status
            continue
        landed = land(store, raw, source, business_date, name, received_at)
        status = "QUARANTINED" if problem else "RECEIVED"
        row = (
            file_id,
            source,
            landed.key,
            landed.checksum,
            landed.size_bytes,
            None,
            received_at,
            business_date,
            status,
            1,
            problem,
            job_run_id,
        )
        _merge_manifest(spark, spark.createDataFrame([row], _MANIFEST_SCHEMA), insert_only=True)
        statuses[name] = status
    return statuses


def delivery_status(
    expected: dict[str, Any],
    business_date: date,
    marker_received_at: datetime | None,
    now: datetime,
) -> str:
    """NOT_DUE before the counterparty's local cut-off; then ON_TIME, LATE or MISSING."""
    hour, minute = (int(x) for x in str(expected["cutoff"]).split(":"))
    cutoff = datetime.combine(business_date, time(hour, minute), ZoneInfo(expected["timezone"]))
    if marker_received_at is not None:
        return "ON_TIME" if marker_received_at <= cutoff else "LATE"
    return "MISSING" if now >= cutoff else "NOT_DUE"


def check_deliveries(spark: SparkSession, business_date: date, now: datetime) -> dict[str, str]:
    """Status of every expected delivery; a MISSING or LATE one raises a SEV2 incident."""
    from spark_jobs.common.incidents import ops_dsn, raise_incident

    result = {}
    # collect() returns naive datetimes in the process's LOCAL zone: astimezone() reads them as
    # local and gives the true instant (replace(tzinfo=UTC) would be off by 5h30 in IST).
    for source, expected in EXPECTED.items():
        key = f"landing/{source}/{business_date.isoformat()}/{marker_name(source, business_date)}"
        rows = spark.table(MANIFEST).where(col("file_name") == key).select("received_at").collect()
        status = delivery_status(
            expected, business_date, rows[0].received_at.astimezone(UTC) if rows else None, now
        )
        result[source] = status
        if status in ("MISSING", "LATE"):
            raise_incident(
                ops_dsn(),
                business_date,
                f"delivery_{status.lower()}:{source}",
                "SEV2",
                f"{expected['counterparty_id']} delivery for {business_date} is {status} "
                f"(cut-off {expected['cutoff']} {expected['timezone']}); its recon does not run",
                check_family="FRESHNESS",
                affected_datasets=["recon.breaks"],
            )
    return result


def load_received(
    source: str,
    business_date: date,
    suffix: str,
    job: str,
    loader: Callable[[SparkSession, bytes, LandedFile, str], LoadResult],
) -> None:
    """Shared entry point of the bronze loaders: load each RECEIVED file of `source` ending in
    `suffix` for the date, raise an incident for each that is not VALIDATED, record the run."""
    import uuid

    from extractors.common.landing import S3Store
    from spark_jobs.common.incidents import ops_dsn, raise_incident
    from spark_jobs.common.spark_session import build_session
    from spark_jobs.ingest.load_bronze import _record_run
    from tessera_core.settings import Settings

    settings = Settings()
    spark = build_session(settings, f"{job}:{source}")
    spark.sparkContext.setLogLevel("WARN")
    run_id, started = str(uuid.uuid4()), datetime.now(UTC)
    store = S3Store(settings)
    pending = (
        spark.table(MANIFEST)
        .where((col("source") == source) & (col("business_date") == business_date))
        .where(col("status").isin("RECEIVED", "LOADED") & col("file_name").endswith(suffix))
        .collect()
    )
    failed = False
    for row in pending:
        raw, _ = store.get(row.file_name)
        landed = LandedFile(
            row.file_name,
            row.checksum_sha256,
            row.size_bytes,
            business_date,
            row.received_at.astimezone(UTC),
        )
        result = loader(spark, raw, landed, run_id)
        print(f"{row.file_name}: {result.status} rows={result.row_count}")
        if result.status != "VALIDATED":
            failed = True
            raise_incident(
                ops_dsn(),
                business_date,
                f"{job}:{Path(row.file_name).name}",
                "SEV2",
                f"{Path(row.file_name).name} is {result.status}; nothing from it reaches silver",
                check_family="STRUCTURE",
                affected_datasets=["recon.pb_positions"],
            )
    if not pending:
        print(f"{source} {business_date}: nothing RECEIVED to load")
    _record_run(
        spark, run_id, f"{job}:{source}", business_date, started, "FAILED" if failed else "SUCCESS"
    )


def main() -> None:
    import argparse
    import uuid

    from extractors.common.landing import S3Store
    from spark_jobs.common.spark_session import build_session
    from tessera_core.settings import Settings

    parser = argparse.ArgumentParser(description="Fetch SFTP deliveries / check expected ones")
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--source", choices=sorted(EXPECTED))
    parser.add_argument("--check-deliveries", action="store_true")
    args = parser.parse_args()

    settings = Settings()
    spark = build_session(settings, "sftp_fetch")
    spark.sparkContext.setLogLevel("WARN")
    if args.check_deliveries:
        print(check_deliveries(spark, args.date, datetime.now(UTC)))
        return
    import os

    import paramiko

    # Host and key differ on the host (localhost:2222) and inside the Airflow container (sftp:22).
    key = paramiko.Ed25519Key.from_private_key_file(
        os.environ.get("TESSERA_SFTP_KEY", str(REPO / ".secrets" / "sftp" / "tessera_ingest"))
    )
    transport = paramiko.Transport(
        (
            os.environ.get("TESSERA_SFTP_HOST", "localhost"),
            int(os.environ.get("TESSERA_SFTP_PORT", "2222")),
        )
    )
    transport.connect(username="tessera_ingest", pkey=key)  # host key: local dev container only
    sftp = paramiko.SFTPClient.from_transport(transport)
    if sftp is None:
        raise SystemExit("could not open an SFTP session as tessera_ingest")
    delivery = fetch_delivery(sftp, args.source, marker_name(args.source, args.date))
    transport.close()
    if delivery is None:
        print(f"{args.source} {args.date}: no marker yet")
        return
    statuses = register_delivery(
        spark,
        S3Store(settings),
        args.source,
        args.date,
        delivery,
        datetime.now(UTC),
        str(uuid.uuid4()),
    )
    for name, status in statuses.items():
        print(f"{name}: {status}")
    quarantined = [n for n, s in statuses.items() if s == "QUARANTINED"]  # incl. a bad marker
    if quarantined:
        from spark_jobs.common.incidents import ops_dsn, raise_incident

        raise_incident(
            ops_dsn(),
            args.date,
            f"delivery_quarantined:{args.source}",
            "SEV2",
            f"{args.source} {args.date}: {quarantined} do not match the marker; not parsed",
            check_family="STRUCTURE",
            affected_datasets=["recon.pb_positions"],
        )


if __name__ == "__main__":
    main()

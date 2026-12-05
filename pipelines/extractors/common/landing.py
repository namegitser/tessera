"""Landing: store received bytes verbatim under a deterministic key (P02 deep dive §1-§2).

The landing object is the evidence of what the vendor sent: the bytes are never parsed and
re-dumped, so `checksum` identifies exactly those bytes, and `ingest_id` (source + checksum)
is the same however often the same file arrives. The Spark loader decides what is a duplicate.
"""

import hashlib
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Protocol

from tessera_core.settings import Settings


class ObjectStore(Protocol):
    """Where landed bytes go. Keys start with the bucket: landing/<source>/<date>/<file>."""

    def put(self, key: str, data: bytes, metadata: dict[str, str]) -> None: ...

    def get(self, key: str) -> tuple[bytes, dict[str, str]]: ...


@dataclass(frozen=True)
class Landed:
    source: str
    business_date: date
    key: str  # landing/<source>/<business_date>/<file_name>
    checksum: str  # sha256 of the exact bytes
    ingest_id: str  # sha256(source | checksum)
    size_bytes: int
    received_at: datetime  # UTC


def checksum(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def ingest_id(source: str, raw_checksum: str) -> str:
    return hashlib.sha256(f"{source}|{raw_checksum}".encode()).hexdigest()


def landing_key(source: str, business_date: date, file_name: str) -> str:
    return f"landing/{source}/{business_date.isoformat()}/{file_name}"


def land(
    store: ObjectStore,
    raw: bytes,
    source: str,
    business_date: date,
    file_name: str,
    received_at: datetime,
    metadata: dict[str, str] | None = None,
) -> Landed:
    """Store the bytes; `metadata` adds facts about the file from the vendor's own index (SEC)."""
    if received_at.tzinfo is None:
        raise ValueError("received_at must be timezone-aware UTC")
    digest = checksum(raw)
    landed = Landed(
        source,
        business_date,
        landing_key(source, business_date, file_name),
        digest,
        ingest_id(source, digest),
        len(raw),
        received_at,
    )
    facts = {"received-at": received_at.isoformat(), "checksum-sha256": digest}
    store.put(landed.key, raw, (metadata or {}) | facts)
    return landed


class S3Store:
    """The real store: S3 API (SeaweedFS locally, Amazon S3 in AWS). Key = bucket/object-key."""

    def __init__(self, settings: Settings) -> None:
        import boto3  # type: ignore[import-untyped]  # no stubs; imported here so pure tests skip it

        self._s3 = boto3.client(
            "s3",
            endpoint_url=settings.s3_endpoint,
            aws_access_key_id=settings.s3_access_key.get_secret_value(),
            aws_secret_access_key=settings.s3_secret_key.get_secret_value(),
            region_name=settings.s3_region,
        )

    def put(self, key: str, data: bytes, metadata: dict[str, str]) -> None:
        bucket, _, name = key.partition("/")
        self._s3.put_object(Bucket=bucket, Key=name, Body=data, Metadata=metadata)

    def get(self, key: str) -> tuple[bytes, dict[str, str]]:
        bucket, _, name = key.partition("/")
        obj = self._s3.get_object(Bucket=bucket, Key=name)
        return obj["Body"].read(), dict(obj["Metadata"])

    def list(self, prefix: str) -> list[str]:
        """Keys (bucket/...) under a prefix, e.g. every file landed for one source and date."""
        bucket, _, name = prefix.partition("/")
        pages = self._s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=name)
        return sorted(f"{bucket}/{o['Key']}" for page in pages for o in page.get("Contents", []))

    def download(self, key: str, path: Path) -> dict[str, str]:
        """Stream an object to a local file (never whole in memory); returns its metadata."""
        bucket, _, name = key.partition("/")
        self._s3.download_file(bucket, name, str(path))
        return dict(self._s3.head_object(Bucket=bucket, Key=name)["Metadata"])

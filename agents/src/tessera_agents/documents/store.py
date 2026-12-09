"""The documents bucket (P10 deep dive §2): originals kept write-once (S3 Object Lock).

Keys are content-addressed (incoming/<sha256>.<ext>), so storing the same bytes twice is one
object. Retention is GOVERNANCE locally (an admin can still clean up a dev bucket with the bypass
header) and COMPLIANCE in AWS (nobody, not even root, can shorten it). SeaweedFS implements Object
Lock, so the local bucket refuses deletes the same way S3 does.
"""

import hashlib
from dataclasses import dataclass
from typing import Any

BUCKET = "tessera-documents"
RETENTION_DAYS = 1  # local: a day is enough to prove the lock; AWS: the records-retention policy


@dataclass(frozen=True)
class Stored:
    document_id: str
    bucket: str
    key: str
    created: bool  # False: these bytes were stored before


def key_for(data: bytes, file_name: str) -> tuple[str, str]:
    document_id = hashlib.sha256(data).hexdigest()
    ext = "eml" if file_name.endswith(".eml") or data[:5] != b"%PDF-" else "pdf"
    return document_id, f"incoming/{document_id}.{ext}"


class S3DocumentStore:  # pragma: no cover (live object store; exercised by the L3c live run)
    def __init__(self, client: Any = None, bucket: str = BUCKET, mode: str = "GOVERNANCE") -> None:
        if client is None:
            import boto3  # type: ignore[import-untyped]

            from tessera_core.settings import Settings

            s = Settings()
            client = boto3.client(
                "s3",
                endpoint_url=s.s3_endpoint,
                aws_access_key_id=s.s3_access_key.get_secret_value(),
                aws_secret_access_key=s.s3_secret_key.get_secret_value(),
                region_name=s.s3_region,
            )
        self.s3, self.bucket, self.mode = client, bucket, mode

    def ensure_bucket(self) -> None:
        """Idempotent: Object Lock can only be switched on when a bucket is created."""
        from botocore.exceptions import ClientError  # type: ignore[import-untyped]

        try:
            self.s3.head_bucket(Bucket=self.bucket)
        except ClientError:
            self.s3.create_bucket(Bucket=self.bucket, ObjectLockEnabledForBucket=True)
        self.s3.put_object_lock_configuration(
            Bucket=self.bucket,
            ObjectLockConfiguration={
                "ObjectLockEnabled": "Enabled",
                "Rule": {"DefaultRetention": {"Mode": self.mode, "Days": RETENTION_DAYS}},
            },
        )

    def put(self, data: bytes, file_name: str) -> Stored:
        from botocore.exceptions import ClientError

        document_id, key = key_for(data, file_name)
        try:
            self.s3.head_object(Bucket=self.bucket, Key=key)
            return Stored(document_id, self.bucket, key, created=False)  # no second locked version
        except ClientError:
            pass
        self.s3.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=data,
            ChecksumAlgorithm="SHA256",  # the store verifies the bytes it was sent
            Metadata={"file-name": file_name[:200]},
        )
        return Stored(document_id, self.bucket, key, created=True)

    def get(self, key: str) -> bytes:
        return bytes(self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read())


class MemoryDocumentStore:
    """For specs: the same contract, a dict instead of a bucket (and no deletes at all)."""

    def __init__(self) -> None:
        self.bucket = "memory-documents"  # never mistaken for the real bucket in s3_uri
        self.objects: dict[str, bytes] = {}

    def ensure_bucket(self) -> None:
        return None

    def put(self, data: bytes, file_name: str) -> Stored:
        document_id, key = key_for(data, file_name)
        created = key not in self.objects
        self.objects.setdefault(key, data)
        return Stored(document_id, self.bucket, key, created)

    def get(self, key: str) -> bytes:
        return self.objects[key]

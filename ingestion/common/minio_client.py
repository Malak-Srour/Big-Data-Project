"""MinIO helper used by every ingestion / processing step.

Thin wrapper around the official `minio` Python SDK. All connection settings come
from environment variables (loaded from `.env` by docker-compose):

    MINIO_ENDPOINT       host:port, no scheme   (default "minio:9000")
    MINIO_ROOT_USER      access key
    MINIO_ROOT_PASSWORD  secret key
    MINIO_SECURE         "true" for HTTPS       (default "false")
    MINIO_BUCKET         project bucket          (default "cfpb")

Bucket layout (created by the `minio-init` service):

    cfpb/raw/         untouched source files (historical ZIP/CSV, API JSON pages)
    cfpb/curated/     cleaned, typed, deduplicated Parquet written by Spark
    cfpb/quarantine/  rows that failed validation, with the reason
    cfpb/quality/     data-quality reports per run
    cfpb/state/       high-water marks and run logs for incremental ingestion

Example:
    >>> from ingestion.common.minio_client import get_client, upload_file, list_objects
    >>> client = get_client()
    >>> upload_file(client, "tests/sample/sample.csv", "raw/sample/sample.csv")
    >>> list_objects(client, prefix="raw/")
"""

from __future__ import annotations

import io
import os
from pathlib import Path

from minio import Minio
from minio.error import S3Error

DEFAULT_BUCKET = "cfpb"
LAYER_PREFIXES = ("raw/", "curated/", "quarantine/", "quality/", "state/")


def bucket_name() -> str:
    """Return the project bucket name from the environment."""
    return os.getenv("MINIO_BUCKET", DEFAULT_BUCKET)


def get_client() -> Minio:
    """Create a MinIO client from environment variables.

    Raises:
        KeyError: if the credentials are not set in the environment.
    """
    return Minio(
        endpoint=os.getenv("MINIO_ENDPOINT", "minio:9000"),
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=os.getenv("MINIO_SECURE", "false").lower() == "true",
    )


def ensure_bucket(client: Minio, bucket: str | None = None) -> str:
    """Create the bucket if it does not exist yet. Returns the bucket name."""
    bucket = bucket or bucket_name()
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)
    return bucket


def upload_file(
    client: Minio,
    local_path: str | Path,
    object_name: str,
    bucket: str | None = None,
    content_type: str = "application/octet-stream",
    metadata: dict | None = None,
) -> str:
    """Upload a local file (streamed, multipart for large files).

    ``metadata`` is stored as S3 user metadata (e.g. ``{"sha256": "..."}``) and can be
    read back with ``object_metadata``. Returns the full object path ``bucket/object_name``.
    """
    bucket = ensure_bucket(client, bucket)
    client.fput_object(
        bucket, object_name, str(local_path), content_type=content_type, metadata=metadata
    )
    return f"{bucket}/{object_name}"


def object_metadata(client: Minio, object_name: str, bucket: str | None = None) -> dict:
    """User metadata of an object, with lower-case keys and without the ``x-amz-meta-`` prefix."""
    stat = client.stat_object(bucket or bucket_name(), object_name)
    prefix = "x-amz-meta-"
    return {
        k.lower()[len(prefix):]: v
        for k, v in (stat.metadata or {}).items()
        if k.lower().startswith(prefix)
    }


def download_file(client: Minio, object_name: str, local_path: str | Path, bucket: str | None = None) -> Path:
    """Download an object to a local file (streamed). Returns the local path."""
    client.fget_object(bucket or bucket_name(), object_name, str(local_path))
    return Path(local_path)


def upload_bytes(
    client: Minio,
    data: bytes,
    object_name: str,
    bucket: str | None = None,
    content_type: str = "application/octet-stream",
) -> str:
    """Upload an in-memory payload (e.g. an API JSON page or a run-log record)."""
    bucket = ensure_bucket(client, bucket)
    client.put_object(
        bucket, object_name, io.BytesIO(data), length=len(data), content_type=content_type
    )
    return f"{bucket}/{object_name}"


def download_bytes(client: Minio, object_name: str, bucket: str | None = None) -> bytes:
    """Read a whole object into memory (use only for small objects such as state files)."""
    response = client.get_object(bucket or bucket_name(), object_name)
    try:
        return response.read()
    finally:
        response.close()
        response.release_conn()


def list_objects(
    client: Minio, prefix: str = "", bucket: str | None = None, recursive: bool = True
) -> list[str]:
    """Return the object names under ``prefix``."""
    return [
        obj.object_name
        for obj in client.list_objects(bucket or bucket_name(), prefix=prefix, recursive=recursive)
    ]


def remove_object(client: Minio, object_name: str, bucket: str | None = None) -> None:
    """Delete one object (used by the raw snapshot retention)."""
    client.remove_object(bucket or bucket_name(), object_name)


def object_exists(client: Minio, object_name: str, bucket: str | None = None) -> bool:
    """True if the object exists."""
    try:
        client.stat_object(bucket or bucket_name(), object_name)
        return True
    except S3Error as exc:
        if exc.code in ("NoSuchKey", "NoSuchObject", "NoSuchBucket"):
            return False
        raise


if __name__ == "__main__":
    # Quick manual check:  python -m ingestion.common.minio_client
    c = get_client()
    b = bucket_name()
    print(f"Connected to {os.getenv('MINIO_ENDPOINT', 'minio:9000')}; bucket '{b}' exists: {c.bucket_exists(b)}")
    for name in list_objects(c):
        print("  ", name)

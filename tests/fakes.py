"""In-memory stand-in for the MinIO client, for fast unit tests without Docker.

Implements only the methods our helpers in ``ingestion/common/minio_client.py`` use.
Integration against the real MinIO server is covered by ``tests/test_smoke.py``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from minio.error import S3Error


def _missing(code: str, bucket: str, name: str | None = None) -> S3Error:
    # minio 7.2.x signature: S3Error(response, code, message, resource, request_id, host_id, ...)
    return S3Error(None, code, "not found", f"/{bucket}/{name or ''}", "test", "test",
                   bucket_name=bucket, object_name=name)


@dataclass
class _Obj:
    object_name: str
    data: bytes
    metadata: dict = field(default_factory=dict)
    last_modified: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    @property
    def size(self) -> int:
        return len(self.data)


@dataclass
class _Stat:
    object_name: str
    size: int
    metadata: dict
    last_modified: datetime | None = None


class _Response:
    def __init__(self, data: bytes):
        self._data = data

    def read(self) -> bytes:
        return self._data

    def close(self) -> None:
        pass

    def release_conn(self) -> None:
        pass


class FakeMinio:
    def __init__(self):
        self.buckets: dict[str, dict[str, _Obj]] = {}

    # buckets
    def bucket_exists(self, bucket: str) -> bool:
        return bucket in self.buckets

    def make_bucket(self, bucket: str) -> None:
        self.buckets.setdefault(bucket, {})

    def _bucket(self, bucket: str) -> dict[str, _Obj]:
        if bucket not in self.buckets:
            raise _missing("NoSuchBucket", bucket)
        return self.buckets[bucket]

    # writes
    def put_object(self, bucket, name, stream, length, content_type=None, metadata=None):
        self._bucket(bucket)[name] = _Obj(name, stream.read(length), _meta(metadata))

    def fput_object(self, bucket, name, path, content_type=None, metadata=None):
        self._bucket(bucket)[name] = _Obj(name, Path(path).read_bytes(), _meta(metadata))

    def remove_object(self, bucket, name):
        self._bucket(bucket).pop(name, None)

    # reads
    def get_object(self, bucket, name):
        try:
            return _Response(self._bucket(bucket)[name].data)
        except KeyError:
            raise _missing("NoSuchKey", bucket, name) from None

    def fget_object(self, bucket, name, path):
        Path(path).write_bytes(self.get_object(bucket, name).read())

    def stat_object(self, bucket, name):
        try:
            obj = self._bucket(bucket)[name]
        except KeyError:
            raise _missing("NoSuchKey", bucket, name) from None
        return _Stat(name, len(obj.data), obj.metadata, obj.last_modified)

    def list_objects(self, bucket, prefix="", recursive=True):
        return [obj for name, obj in sorted(self._bucket(bucket).items()) if name.startswith(prefix)]


def _meta(metadata: dict | None) -> dict:
    return {f"x-amz-meta-{k}": str(v) for k, v in (metadata or {}).items()}

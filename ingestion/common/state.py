"""Run ids, run logs and the high-water mark, all stored in MinIO under ``state/``.

Layout in the bucket:

    state/high_water_mark.json            {"date_received": "2025-11-18", "source": ..., "run_id": ..., "updated_at": ...}
    state/run_logs/<step>/<run_id>.json   one JSON document per run of a step

Every pipeline step wraps its work in ``RunLog``. The log is written at the end,
with status "succeeded" or "failed" (and the error message), so a failed run
is always visible, never silent.

Example:
    >>> with RunLog(client, step="api_collector") as log:
    ...     log.details["pages"] = 12
"""

from __future__ import annotations

import json
import traceback
import uuid
from datetime import date, datetime, timezone
from typing import Callable

from minio import Minio
from minio.error import S3Error

from ingestion.common import minio_client

HIGH_WATER_MARK_OBJECT = "state/high_water_mark.json"
RUN_LOG_PREFIX = "state/run_logs/"


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def new_run_id() -> str:
    """Sortable, unique run id, e.g. ``20261121T094501Z-3f9a1c``."""
    return f"{utc_now():%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"


def read_json(client: Minio, object_name: str) -> dict | None:
    """Read a small JSON object; None if it does not exist."""
    try:
        return json.loads(minio_client.download_bytes(client, object_name))
    except S3Error as exc:
        if exc.code in ("NoSuchKey", "NoSuchObject"):
            return None
        raise


def write_json(client: Minio, object_name: str, payload: dict) -> str:
    data = json.dumps(payload, indent=2, default=str).encode("utf-8")
    return minio_client.upload_bytes(client, data, object_name, content_type="application/json")


# --------------------------------------------------------------------------- high-water mark
def read_high_water_mark(client: Minio) -> date | None:
    """Latest ``date_received`` already loaded, or None before the first load."""
    doc = read_json(client, HIGH_WATER_MARK_OBJECT)
    return date.fromisoformat(doc["date_received"]) if doc else None


def advance_high_water_mark(client: Minio, new_mark: date, source: str, run_id: str) -> bool:
    """Move the mark forward (never backwards). Returns True if it changed."""
    current = read_high_water_mark(client)
    if current is not None and new_mark <= current:
        return False
    write_json(
        client,
        HIGH_WATER_MARK_OBJECT,
        {
            "date_received": new_mark.isoformat(),
            "previous": current.isoformat() if current else None,
            "source": source,
            "run_id": run_id,
            "updated_at": utc_now().isoformat(),
        },
    )
    return True


# --------------------------------------------------------------------------- run logs
def note_high_water_mark(log: "RunLog") -> None:
    """RunLog hook: record the high-water mark the NEXT run will start from.

    Written on every outcome (new data, nothing new, blocked, failed), so each
    run log shows the mark that was in force when the run ended.
    """
    mark = read_high_water_mark(log.client)
    log.details["high_water_mark_for_next_run"] = mark.isoformat() if mark else None


class RunLog:
    """Context manager that records one run of a pipeline step in ``state/run_logs/``.

    On normal exit the status is "succeeded"; on an exception it is "failed" with
    the error, and the exception is re-raised (the caller still sees the failure).
    """

    def __init__(self, client: Minio, step: str, run_id: str | None = None,
                 on_exit: Callable[["RunLog"], None] | None = None):
        self.client = client
        self.step = step
        self.run_id = run_id or new_run_id()
        self.details: dict = {}
        self.started_at: datetime | None = None
        self.object_name = f"{RUN_LOG_PREFIX}{step}/{self.run_id}.json"
        # Called just before the log is written, also after a failure (e.g. note_high_water_mark).
        self.on_exit = on_exit

    def __enter__(self) -> "RunLog":
        self.started_at = utc_now()
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        if self.on_exit is not None:
            try:
                self.on_exit(self)
            except Exception as hook_exc:  # noqa: BLE001 - the log itself must still be written
                self.details["on_exit_error"] = f"{type(hook_exc).__name__}: {hook_exc}"
        finished = utc_now()
        record = {
            "step": self.step,
            "run_id": self.run_id,
            "status": "succeeded" if exc is None else "failed",
            "started_at": self.started_at.isoformat(),
            "finished_at": finished.isoformat(),
            "duration_s": round((finished - self.started_at).total_seconds(), 2),
            "details": self.details,
        }
        if exc is not None:
            record["error"] = f"{exc_type.__name__}: {exc}"
            record["traceback"] = "".join(traceback.format_exception(exc_type, exc, tb))[-4000:]
        write_json(self.client, self.object_name, record)
        print(f"[{self.step}] run {self.run_id} {record['status']} in {record['duration_s']}s "
              f"-> {minio_client.bucket_name()}/{self.object_name}")
        return False  # never swallow exceptions

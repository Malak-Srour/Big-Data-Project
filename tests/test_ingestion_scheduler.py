"""Unit tests for ingestion/scheduler.py (no Docker, no real pipeline)."""

from __future__ import annotations

import sys
from datetime import datetime, timezone

import pytest

from ingestion import scheduler


def test_seconds_until_later_today():
    now = datetime(2025, 3, 1, 1, 30, tzinfo=timezone.utc)
    assert scheduler.seconds_until("02:00", now) == 30 * 60


def test_seconds_until_rolls_over_to_tomorrow():
    now = datetime(2025, 3, 1, 3, 0, tzinfo=timezone.utc)
    assert scheduler.seconds_until("02:00", now) == 23 * 3600


@pytest.mark.parametrize(
    "code, expected",
    [
        ("pass", "succeeded"),
        ("raise NotImplementedError('todo')", "skipped"),
        ("raise SystemExit(2)", "failed"),
    ],
)
def test_run_step_status(code, expected):
    assert scheduler.run_step("x", [sys.executable, "-c", code]) == expected


def test_pipeline_stops_at_first_failure(monkeypatch):
    monkeypatch.setattr(scheduler, "STEPS", {
        "a": [sys.executable, "-c", "pass"],
        "b": [sys.executable, "-c", "raise SystemExit(1)"],
        "c": [sys.executable, "-c", "pass"],
    })
    monkeypatch.setattr("ingestion.common.minio_client.get_client", lambda: (_ for _ in ()).throw(KeyError("no env")))
    with pytest.raises(RuntimeError, match="'b' failed"):
        scheduler.run_pipeline(["a", "b", "c"])

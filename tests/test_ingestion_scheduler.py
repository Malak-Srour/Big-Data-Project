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


# --------------------------------------------------------------------------- snapshot fallback
# Each fake step is a tiny Python process that behaves like the real step's exit:
OK = [sys.executable, "-c", "pass"]                                       # succeeded
UNCHANGED = [sys.executable, "-c", "print('[x] result=unchanged')"]      # exit 0, nothing new
BLOCKED = [sys.executable, "-c", "raise SystemExit(3)"]                  # HTTP 403
FAILED = [sys.executable, "-c", "raise SystemExit(2)"]
DEFAULT = ["collect", "process", "load", "aggregate"]


@pytest.fixture()
def fake_steps(monkeypatch):
    """Returns a function that sets the behaviour of every step; no MinIO (no run log)."""
    monkeypatch.setattr("ingestion.common.minio_client.get_client",
                        lambda: (_ for _ in ()).throw(KeyError("no env")))
    monkeypatch.setattr(scheduler, "SNAPSHOT_FALLBACK", True)

    def configure(collect=OK, snapshot=OK, heavy=OK):
        monkeypatch.setattr(scheduler, "STEPS", {
            "collect": collect, "snapshot": snapshot,
            "process": heavy, "load": heavy, "aggregate": heavy,
        })
    return configure


def test_run_step_blocked_and_unchanged():
    assert scheduler.run_step("x", BLOCKED) == "blocked"
    assert scheduler.run_step("x", UNCHANGED) == "unchanged"


def test_blocked_collect_falls_back_to_snapshot_and_continues(fake_steps):
    fake_steps(collect=BLOCKED, snapshot=OK)
    results = scheduler.run_pipeline(DEFAULT)
    assert results == {"collect": "blocked", "snapshot": "succeeded",
                       "process": "succeeded", "load": "succeeded", "aggregate": "succeeded"}


def test_blocked_collect_without_fallback_stops(fake_steps, monkeypatch):
    fake_steps(collect=BLOCKED)
    monkeypatch.setattr(scheduler, "SNAPSHOT_FALLBACK", False)
    with pytest.raises(scheduler.PipelineFailed, match="blocked"):
        scheduler.run_pipeline(DEFAULT)


def test_blocked_collect_and_failed_snapshot_stops(fake_steps):
    fake_steps(collect=BLOCKED, snapshot=FAILED, heavy=FAILED)
    with pytest.raises(scheduler.PipelineFailed, match="snapshot failed"):
        scheduler.run_pipeline(DEFAULT)


def test_unchanged_snapshot_skips_heavy_steps(fake_steps):
    fake_steps(collect=BLOCKED, snapshot=UNCHANGED, heavy=FAILED)  # heavy steps must not run
    results = scheduler.run_pipeline(DEFAULT)
    assert results == {"collect": "blocked", "snapshot": "unchanged",
                       "process": "skipped", "load": "skipped", "aggregate": "skipped"}


def test_force_runs_heavy_steps_even_when_unchanged(fake_steps):
    fake_steps(collect=BLOCKED, snapshot=UNCHANGED, heavy=OK)
    results = scheduler.run_pipeline(DEFAULT, force=True)
    assert results["process"] == results["load"] == results["aggregate"] == "succeeded"


def test_explicit_snapshot_steps(fake_steps):
    fake_steps(collect=FAILED, snapshot=OK)  # collect is not part of this run
    results = scheduler.run_pipeline(["snapshot", "process", "load", "aggregate"])
    assert "collect" not in results and results["process"] == "succeeded"


def test_heavy_steps_alone_always_run(fake_steps):
    fake_steps(heavy=OK)  # no ingestion step in this run -> nothing to compare
    assert scheduler.run_pipeline(["process"]) == {"process": "succeeded"}


def test_main_force_flag_and_exit_codes(fake_steps):
    fake_steps(collect=BLOCKED, snapshot=UNCHANGED, heavy=OK)
    assert scheduler.main(["--once", "--force"]) == 0
    fake_steps(collect=BLOCKED, snapshot=BLOCKED)
    assert scheduler.main(["--once"]) == 1


def test_run_log_records_fallback(monkeypatch):
    import json

    from ingestion.common import minio_client
    from tests.fakes import FakeMinio

    monkeypatch.setenv("MINIO_BUCKET", "cfpb")
    fake = FakeMinio()
    fake.make_bucket("cfpb")
    monkeypatch.setattr("ingestion.common.minio_client.get_client", lambda: fake)
    monkeypatch.setattr(scheduler, "SNAPSHOT_FALLBACK", True)
    monkeypatch.setattr(scheduler, "STEPS", {"collect": BLOCKED, "snapshot": UNCHANGED,
                                             "process": OK, "load": OK, "aggregate": OK})
    scheduler.run_pipeline(DEFAULT)
    name = minio_client.list_objects(fake, prefix="state/run_logs/scheduler/")[0]
    log = json.loads(fake.get_object("cfpb", name).read())
    assert log["status"] == "succeeded"
    assert log["details"]["steps"]["collect"] == "blocked"
    assert log["details"]["steps"]["snapshot"] == "unchanged"
    assert any("no new data" in note for note in log["details"]["notes"])

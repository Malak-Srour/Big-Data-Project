"""Unit tests for ingestion/historical_load.py and ingestion/common/state.py (no Docker needed)."""

from __future__ import annotations

import csv
import json
import zipfile
from datetime import date
from pathlib import Path

import pytest

from ingestion import historical_load
from ingestion.common import minio_client, state
from tests.fakes import FakeMinio

SAMPLE_CSV = Path(__file__).parent / "sample" / "sample.csv"


@pytest.fixture()
def client(monkeypatch):
    monkeypatch.setenv("MINIO_BUCKET", "cfpb")
    fake = FakeMinio()
    fake.make_bucket("cfpb")
    return fake


@pytest.fixture()
def sample_zip(tmp_path) -> Path:
    """A tiny complaints.csv.zip built from the dev sample (+ one non-debt row)."""
    with open(SAMPLE_CSV, encoding="utf-8", newline="") as fh:
        rows = list(csv.reader(fh))
    header, body = rows[0], rows[1:201]
    other = list(body[0])
    other[header.index("Product")] = "Mortgage"
    other[header.index("Date received")] = "2099-01-01"  # must NOT become the high-water mark
    csv_path = tmp_path / "complaints.csv"
    with open(csv_path, "w", encoding="utf-8", newline="") as fh:
        csv.writer(fh, lineterminator="\n").writerows([header, *body, other])
    zip_path = tmp_path / "complaints.csv.zip"
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.write(csv_path, "complaints.csv")
    return zip_path


def test_scan_zip_counts_and_high_water_mark(sample_zip):
    scan = historical_load.scan_zip(sample_zip)
    assert scan["rows_total"] == 201
    assert scan["rows_product"] == 200
    assert scan["rows_malformed"] == 0
    with open(SAMPLE_CSV, encoding="utf-8", newline="") as fh:
        expected = max(r["Date received"] for _, r in zip(range(200), csv.DictReader(fh)))
    assert scan["max_date_received"] == expected


def test_run_uploads_unchanged_and_writes_state(client, sample_zip):
    details = historical_load.run(str(sample_zip), client=client)

    assert details["uploaded"] is True
    stored = client.get_object("cfpb", details["object"]).read()
    assert stored == sample_zip.read_bytes()  # raw layer = byte-for-byte copy
    assert minio_client.object_metadata(client, details["object"])["sha256"] == details["sha256"]

    mark = state.read_high_water_mark(client)
    assert mark == date.fromisoformat(details["scan"]["max_date_received"])

    logs = minio_client.list_objects(client, prefix="state/run_logs/historical_load/")
    assert len(logs) == 1
    log = json.loads(client.get_object("cfpb", logs[0]).read())
    assert log["status"] == "succeeded"


def test_run_is_idempotent(client, sample_zip):
    first = historical_load.run(str(sample_zip), client=client)
    second = historical_load.run(str(sample_zip), client=client)
    assert second["uploaded"] is False
    assert second["object"] == first["object"]
    zips = [n for n in minio_client.list_objects(client, prefix="raw/historical/") if n.endswith(".zip")]
    assert len(zips) == 1


def test_failed_run_is_logged(client, tmp_path):
    with pytest.raises(FileNotFoundError):
        historical_load.run(str(tmp_path / "missing.zip"), client=client)
    logs = minio_client.list_objects(client, prefix="state/run_logs/historical_load/")
    log = json.loads(client.get_object("cfpb", logs[0]).read())
    assert log["status"] == "failed" and "FileNotFoundError" in log["error"]


def test_high_water_mark_never_moves_backwards(client):
    assert state.advance_high_water_mark(client, date(2025, 5, 1), "test", "r1") is True
    assert state.advance_high_water_mark(client, date(2025, 4, 1), "test", "r2") is False
    assert state.read_high_water_mark(client) == date(2025, 5, 1)

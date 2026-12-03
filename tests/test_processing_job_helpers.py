"""Unit tests for the non-Spark helpers of processing/spark_job.py (no JVM is started).

Snapshot choice, clean-up of old staging folders, and the guard that keeps
`--sample` away from the real curated layer.
"""

from __future__ import annotations

import io
import zipfile
from datetime import datetime, timedelta, timezone

import pytest

from processing import spark_job
from tests.fakes import FakeMinio


@pytest.fixture()
def client(monkeypatch):
    monkeypatch.setenv("MINIO_BUCKET", "cfpb")
    fake = FakeMinio()
    fake.make_bucket("cfpb")
    return fake


def put_zip(client, name: str, sha256: str, age_min: int = 0) -> None:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("complaints.csv", "Date received,Product\n2026-11-01,Debt collection\n")
    data = buf.getvalue()
    client.put_object("cfpb", name, io.BytesIO(data), len(data), metadata={"sha256": sha256})
    client.buckets["cfpb"][name].last_modified = datetime.now(timezone.utc) - timedelta(minutes=age_min)


def test_latest_historical_object_is_the_newest_upload(client):
    day = "raw/historical/ingest_date=2026-11-05/"
    put_zip(client, "raw/historical/ingest_date=2026-11-04/complaints.csv.zip", "a" * 64, age_min=60)
    put_zip(client, day + "complaints.csv.zip", "b" * 64, age_min=10)
    put_zip(client, day + "complaints-cccccccc.csv.zip", "c" * 64, age_min=1)
    assert spark_job.latest_historical_object(client) == day + "complaints-cccccccc.csv.zip"


def test_stage_historical_removes_older_stage_folders(client, tmp_path, monkeypatch):
    monkeypatch.setattr(spark_job, "STAGE_DIR", tmp_path)
    old_sha, other = tmp_path / ("0" * 64), tmp_path / "my_notes"
    old_sha.mkdir()
    (old_sha / "complaints.csv").write_text("old")
    (tmp_path / "ingest_date=2026-11-01").mkdir()
    other.mkdir()                                   # not one of ours -> kept
    name = "raw/historical/ingest_date=2026-11-05/complaints.csv.zip"
    put_zip(client, name, "f" * 64)

    csv_path, meta = spark_job.stage_historical(client, name)
    assert csv_path == tmp_path / ("f" * 64) / "complaints.csv" and csv_path.is_file()
    assert sorted(p.name for p in tmp_path.iterdir()) == ["f" * 64, "my_notes"]

    # staged again (cached): nothing to download, still only the current folder
    assert spark_job.stage_historical(client, name)[0] == csv_path


def test_stage_cleanup_failure_does_not_fail_the_job(client, tmp_path, monkeypatch):
    monkeypatch.setattr(spark_job, "STAGE_DIR", tmp_path)
    (tmp_path / ("0" * 64)).mkdir()

    def broken(*args, **kwargs):
        raise OSError("disk says no")
    monkeypatch.setattr(spark_job.shutil, "rmtree", broken)
    name = "raw/historical/ingest_date=2026-11-05/complaints.csv.zip"
    put_zip(client, name, "f" * 64)
    assert spark_job.stage_historical(client, name)[0].is_file()
    assert (tmp_path / ("0" * 64)).exists()


def test_sample_run_refuses_the_real_bucket(monkeypatch, capsys):
    def no_spark(*args, **kwargs):
        raise AssertionError("Spark must not start")
    monkeypatch.setattr(spark_job, "build_spark", no_spark)
    assert spark_job.main(["--sample", "--no-api"]) == 2
    assert "--output-base data/local_run" in capsys.readouterr().err


def test_sample_guard_lets_explicit_choices_through(monkeypatch):
    calls = []

    def fake_spark(*args, **kwargs):
        calls.append(kwargs)
        raise RuntimeError("stop here")             # we only check that the guard let it through
    monkeypatch.setattr(spark_job, "build_spark", fake_spark)
    for argv in (["--sample", "--output-base", "data/local_run"],
                 ["--sample", "--allow-overwrite-curated"]):
        with pytest.raises(RuntimeError, match="stop here"):
            spark_job.main(argv)
    assert calls == [{"s3": False}, {"s3": True}]


def test_quality_gate_exit_code_is_not_the_blocked_code():
    from ingestion import scheduler

    assert spark_job.EXIT_QUALITY_GATE == scheduler.EXIT_QUALITY_GATE != scheduler.EXIT_BLOCKED


def test_gate_message_names_every_failed_check():
    report = {"checks": {"quarantine_share_ok": False, "cube_reconciled": False},
              "quarantine_share": 0.2, "max_quarantine_share": 0.05, "rows_curated": 10,
              "monthly_cube": {"complaints_sum": 9}}
    message = spark_job.gate_message(report)
    assert "20.0% of rows quarantined (limit 5%)" in message
    assert "monthly cube sums to 9 complaints, curated has 10" in message


def test_cube_is_written_under_the_output_base():
    assert spark_job.CUBE_PATH == "aggregates/monthly_cube"
    written = []

    class FakeWriter:
        def __init__(self):
            self.write = self

        def coalesce(self, n):
            return self

        def mode(self, mode):
            assert mode == "overwrite"
            return self

        def parquet(self, path):
            written.append(path)

    assert spark_job.write_cube(FakeWriter(), "data/local_run") == "data/local_run/aggregates/monthly_cube"
    assert written == ["data/local_run/aggregates/monthly_cube"]

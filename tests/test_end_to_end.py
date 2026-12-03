"""End-to-end tests of the ingestion + processing half of the pipeline.

    sample.csv -> ZIP -> historical_load -> MinIO raw -> spark_job -> curated / quality

* test_local_spark_job:   Spark job with local folders only (no MinIO).
* test_quality_gate_stops_bad_data: 10 % broken rows -> exit code 4, previous curated
                          layer and cube left unchanged (the gate catches a real problem).
* test_minio_pipeline:    the real path through MinIO and S3A, in a separate bucket
                          "cfpb-e2e-test" that is emptied afterwards (real data untouched).

Both need the pipeline container (Java 17 + Linux filesystem; on Windows, Hadoop
needs winutils.exe to write files, so they are skipped there). The MongoDB part
is tested separately: tests/test_database_load.py (loader on the dev sample) and
tests/test_database_*.py (queries and aggregates).
"""

from __future__ import annotations

import csv
import json
import os
import zipfile
from pathlib import Path

import pytest

from processing import spark_job

SAMPLE_CSV = Path(__file__).parent / "sample" / "sample.csv"
E2E_BUCKET = "cfpb-e2e-test"

needs_linux = pytest.mark.skipif(os.name == "nt", reason="Hadoop file writes need winutils on Windows; run in Docker")


def sample_rows() -> int:
    with open(SAMPLE_CSV, encoding="utf-8", newline="") as fh:
        return sum(1 for _ in csv.reader(fh)) - 1


@needs_linux
def test_local_spark_job(spark, tmp_path):
    report = spark_job.run(spark, "e2e-local", output_base=str(tmp_path), input_csv=str(SAMPLE_CSV),
                           include_api=False)
    assert report["passed"] is True
    assert report["rows_product"] == sample_rows()
    curated = spark.read.parquet(str(tmp_path / spark_job.CURATED_PATH))
    assert curated.count() == report["rows_curated"]
    assert curated.select("complaint_id").distinct().count() == curated.count()  # no duplicates
    saved = json.loads((tmp_path / "quality" / "run_id=e2e-local.json").read_text())
    assert saved["rows_curated"] == report["rows_curated"]

    # derived fields: year_month matches date_received, the lag is never negative
    from pyspark.sql import functions as F
    assert curated.where(F.col("year_month") != F.date_format("date_received", "yyyy-MM")).count() == 0
    assert curated.where(F.col("processing_lag_days") < 0).count() == 0
    assert saved["processing_lag_days"]["negative"] == 0

    # the monthly cube is written under the output base and adds up to the curated rows
    cube = spark.read.parquet(str(tmp_path / spark_job.CUBE_PATH))
    assert cube.agg(F.sum("complaints")).first()[0] == report["rows_curated"]
    assert saved["monthly_cube"]["reconciled"] is True
    assert saved["monthly_cube"]["rows"] == cube.count()


def write_bad_csv(path: Path, every: int = 10) -> int:
    """Copy of the sample where every `every`-th row has an unknown state code (a real
    quarantine reason). Returns the number of broken rows."""
    with open(SAMPLE_CSV, encoding="utf-8", newline="") as src,             open(path, "w", encoding="utf-8", newline="") as dst:
        reader, writer = csv.reader(src), csv.writer(dst)
        header = next(reader)
        writer.writerow(header)
        i_state, broken = header.index("State"), 0
        for n, row in enumerate(reader):
            if n % every == 0:
                row[i_state], broken = "ZZ", broken + 1
            writer.writerow(row)
    return broken


class _KeepSession:
    """The shared test SparkSession, with stop() disabled (spark_job.main stops its session)."""

    def __init__(self, spark):
        self._spark = spark

    def __getattr__(self, name):
        return getattr(self._spark, name)

    def stop(self):
        pass


@needs_linux
def test_quality_gate_stops_bad_data(spark, tmp_path, monkeypatch, capsys):
    """Brief section 14: the gate catches a real problem.

    10 % of the rows get an invalid state code (limit: 5 %). The job must exit with
    code 4, write the quality report and the quarantine, and leave the previous
    curated layer and cube exactly as they were.
    """
    good = spark_job.run(spark, "gate-good", output_base=str(tmp_path), input_csv=str(SAMPLE_CSV),
                         include_api=False)
    curated_files = sorted(p.name for p in (tmp_path / spark_job.CURATED_PATH).rglob("*.parquet"))
    cube_files = sorted(p.name for p in (tmp_path / spark_job.CUBE_PATH).rglob("*.parquet"))

    bad_csv = tmp_path / "bad.csv"
    broken = write_bad_csv(bad_csv)
    assert broken / sample_rows() > 0.05
    monkeypatch.setattr(spark_job, "build_spark", lambda *a, **k: _KeepSession(spark))
    code = spark_job.main(["--input-csv", str(bad_csv), "--output-base", str(tmp_path), "--no-api"])

    assert code == spark_job.EXIT_QUALITY_GATE == 4
    assert "QUALITY GATE FAILED" in capsys.readouterr().out
    reports = [json.loads(p.read_text()) for p in (tmp_path / "quality").glob("*.json")]
    failed = next(r for r in reports if r["run_id"] != "gate-good")
    assert failed["passed"] is False and failed["checks"]["quarantine_share_ok"] is False
    assert failed["quarantined_by_reason"]["unknown_state"] >= broken
    assert (tmp_path / "quarantine" / f"run_id={failed['run_id']}").is_dir()
    # nothing replaced: same files, same row count as the good run
    assert sorted(p.name for p in (tmp_path / spark_job.CURATED_PATH).rglob("*.parquet")) == curated_files
    assert sorted(p.name for p in (tmp_path / spark_job.CUBE_PATH).rglob("*.parquet")) == cube_files
    assert spark.read.parquet(str(tmp_path / spark_job.CURATED_PATH)).count() == good["rows_curated"]


@pytest.fixture()
def e2e_bucket(monkeypatch):
    from ingestion.common import minio_client

    try:
        client = minio_client.get_client()
        client.bucket_exists(E2E_BUCKET)
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"MinIO not reachable: {exc}")
    monkeypatch.setenv("MINIO_BUCKET", E2E_BUCKET)
    minio_client.ensure_bucket(client, E2E_BUCKET)
    yield client
    for name in minio_client.list_objects(client, bucket=E2E_BUCKET):
        client.remove_object(E2E_BUCKET, name)
    client.remove_bucket(E2E_BUCKET)


@needs_linux
def test_minio_pipeline(e2e_bucket, tmp_path, monkeypatch):
    from ingestion import historical_load
    from ingestion.common import minio_client, state

    zip_path = tmp_path / "complaints.csv.zip"
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.write(SAMPLE_CSV, "complaints.csv")

    details = historical_load.run(str(zip_path), client=e2e_bucket)
    assert details["uploaded"] is True
    assert state.read_high_water_mark(e2e_bucket) is not None

    monkeypatch.setattr(spark_job, "STAGE_DIR", tmp_path / "stage")
    spark = spark_job.build_spark("e2e-test", s3=True)
    base = f"s3a://{E2E_BUCKET}"
    report = spark_job.run(spark, "e2e-minio", output_base=base, client=e2e_bucket)
    assert report["passed"] and report["rows_product"] == sample_rows()

    curated = spark.read.parquet(f"{base}/{spark_job.CURATED_PATH}")
    assert curated.count() == report["rows_curated"]
    assert minio_client.object_exists(e2e_bucket, "quality/run_id=e2e-minio.json")
    cube = spark.read.parquet(f"{base}/{spark_job.CUBE_PATH}")
    assert cube.groupBy().sum("complaints").first()[0] == report["rows_curated"]

    # idempotent: a second run gives the same curated data
    again = spark_job.run(spark, "e2e-minio-2", output_base=base, client=e2e_bucket)
    assert again["rows_curated"] == report["rows_curated"]

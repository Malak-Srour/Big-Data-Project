"""End-to-end tests of the ingestion + processing half of the pipeline.

    sample.csv -> ZIP -> historical_load -> MinIO raw -> spark_job -> curated / quality

* test_local_spark_job:   Spark job with local folders only (no MinIO).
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

    # idempotent: a second run gives the same curated data
    again = spark_job.run(spark, "e2e-minio-2", output_base=base, client=e2e_bucket)
    assert again["rows_curated"] == report["rows_curated"]

"""Smoke tests: is the infrastructure up and wired correctly?

Owners: both (integration + testing).

Run inside the pipeline container:  make test
(equivalent: docker compose exec -T pipeline pytest -v tests)

These tests do not check pipeline logic - only that:
  1. MinIO is reachable and bucket "cfpb" exists with its layer prefixes;
  2. MongoDB is reachable and accepts the configured credentials;
  3. PySpark can start a local session and read tests/sample/sample.csv
     with the explicit CFPB schema.
"""

from __future__ import annotations

import csv
from pathlib import Path

import pytest

from database import mongo_client
from ingestion.common import minio_client

SAMPLE_CSV = Path(__file__).parent / "sample" / "sample.csv"


# --------------------------------------------------------------------------- MinIO
def test_minio_reachable_and_bucket_exists():
    client = minio_client.get_client()
    bucket = minio_client.bucket_name()
    assert client.bucket_exists(bucket), f"bucket '{bucket}' missing - did minio-init run?"


@pytest.mark.parametrize("prefix", minio_client.LAYER_PREFIXES)
def test_minio_layer_prefixes_exist(prefix):
    client = minio_client.get_client()
    objects = minio_client.list_objects(client, prefix=prefix)
    assert objects, f"prefix '{prefix}' is empty - expected at least the .keep marker"


def test_minio_upload_and_list_roundtrip():
    client = minio_client.get_client()
    name = "state/_smoke_test/hello.txt"
    minio_client.upload_bytes(client, b"hello", name, content_type="text/plain")
    try:
        assert name in minio_client.list_objects(client, prefix="state/_smoke_test/")
        assert minio_client.download_bytes(client, name) == b"hello"
    finally:
        client.remove_object(minio_client.bucket_name(), name)


# ------------------------------------------------------------------------- MongoDB
def test_mongodb_reachable():
    assert mongo_client.ping(), f"MongoDB not reachable at {mongo_client.build_uri().split('@')[-1]}"


def test_mongodb_server_info():
    info = mongo_client.server_info()
    assert info["version"].startswith("7."), info


# --------------------------------------------------------------------------- Spark
@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("cfpb-smoke-test")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_sample_header_matches_schema():
    from processing.schema import RAW_COLUMNS

    with open(SAMPLE_CSV, encoding="utf-8", newline="") as fh:
        header = next(csv.reader(fh))
    assert header == RAW_COLUMNS


def test_spark_reads_sample(spark):
    from processing.schema import CSV_READ_OPTIONS, RAW_SCHEMA

    df = spark.read.options(**CSV_READ_OPTIONS).schema(RAW_SCHEMA).csv(str(SAMPLE_CSV))
    with open(SAMPLE_CSV, encoding="utf-8", newline="") as fh:
        expected_rows = sum(1 for _ in csv.reader(fh)) - 1

    assert df.count() == expected_rows == 5000
    assert df.columns == [f.name for f in RAW_SCHEMA.fields]
    # Every row is Debt collection, and typed columns parsed (no nulls from bad casts).
    assert df.filter(df["Product"] != "Debt collection").count() == 0
    assert df.filter(df["Date received"].isNull()).count() == 0
    assert df.filter(df["Complaint ID"].isNull()).count() == 0

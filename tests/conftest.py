"""Pytest configuration shared by all tests.

* makes the repository root importable (ingestion, processing, database, tests.fakes)
* provides one local SparkSession for the whole test run (starting Spark is slow)
* keeps the aggregate builders away from the real monthly cube in MinIO
"""

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


@pytest.fixture(autouse=True)
def _no_real_monthly_cube(monkeypatch):
    """Keep build_aggregates() in the MongoDB tests away from the REAL monthly cube.

    The `cube` builder reads aggregates/monthly_cube/ from the real bucket with Spark.
    In tests that would load the real data into a test database (and start Spark
    for nothing), so it is pointed at a prefix that never exists: the builder is
    "skipped". tests/test_database_volume_channel_lag.py tests the builder itself.
    """
    try:
        from database import aggregates
    except ImportError:  # e.g. a local venv without the database dependencies
        return
    monkeypatch.setattr(aggregates, "CUBE_PREFIX", "tests/no-monthly-cube/")


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("cfpb-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()

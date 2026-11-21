"""Tests for Z3: loading the development sample into MongoDB (database/load_mongo.py).

They use a separate database `cfpb_test` (dropped at the end), never the real `cfpb`.
Run:  docker compose exec -T pipeline pytest -v tests/test_database_load.py
"""

from datetime import datetime

import pytest

from database import mongo_client
from database.load_mongo import COMPLAINTS, LOAD_RUNS, read_sample, run_load

TEST_DB = "cfpb_test"
SAMPLE_ROWS = 5000


@pytest.fixture(scope="module")
def spark():
    """Small local Spark session, same settings as the smoke tests."""
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("cfpb-test-load")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="module")
def db():
    client = mongo_client.get_client()
    client.drop_database(TEST_DB)
    yield client[TEST_DB]
    client.drop_database(TEST_DB)
    client.close()


@pytest.fixture(scope="module")
def two_loads(db, spark):
    """Load the sample twice in a row; both tests below look at the result."""
    first = run_load(db, spark, "sample")
    second = run_load(db, spark, "sample")
    return first, second


def test_read_sample_matches_contract(spark):
    df = read_sample(spark)
    row = df.first().asDict()
    assert df.count() == SAMPLE_ROWS
    assert isinstance(row["timely"], bool) or row["timely"] is None
    assert isinstance(row["tags"], list)
    # No empty strings left anywhere (they became null).
    assert df.filter("state = '' OR sub_issue = '' OR company = ''").count() == 0


def test_load_is_idempotent(db, two_loads):
    first, second = two_loads
    assert first["status"] == "success"
    assert first["inserted"] == SAMPLE_ROWS
    # Second run: every complaint already exists -> nothing inserted, no duplicates.
    assert second["inserted"] == 0
    assert second["matched"] == SAMPLE_ROWS
    assert db[COMPLAINTS].count_documents({}) == SAMPLE_ROWS


def test_documents_have_contract_shape(db, two_loads):
    doc = db[COMPLAINTS].find_one()
    assert isinstance(doc["date_received"], datetime)
    assert doc["product"] == "Debt collection"
    assert isinstance(doc["tags"], list)
    assert "complaint_what_happened" not in doc  # narrative is not loaded
    assert "complaint_id" not in doc  # it is the _id
    assert doc["_meta"]["source"] == "sample"


def test_load_runs_recorded(db, two_loads):
    runs = list(db[LOAD_RUNS].find())
    assert len(runs) == 2
    assert all(r["status"] == "success" and r["rows_read"] == SAMPLE_ROWS for r in runs)
    assert all(r["finished_at"] >= r["started_at"] for r in runs)

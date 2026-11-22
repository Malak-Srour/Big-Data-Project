"""Tests for Z3: loading the development sample into MongoDB (database/load_mongo.py).

They use a separate database `cfpb_test` (dropped at the end), never the real `cfpb`.
The `spark` fixture is the shared session from tests/conftest.py.
Run:  docker compose exec -T pipeline pytest -v tests/test_database_load.py
"""

from datetime import datetime

import pytest

from database import mongo_client
from database.load_mongo import COMPLAINTS, LOAD_RUNS, read_sample, run_load

TEST_DB = "cfpb_test"


@pytest.fixture(scope="module")
def db():
    client = mongo_client.get_client()
    client.drop_database(TEST_DB)
    yield client[TEST_DB]
    client.drop_database(TEST_DB)
    client.close()


@pytest.fixture(scope="module")
def expected_rows(spark):
    """Rows that survive the Spark job's cleaning (validation may set a few aside)."""
    return read_sample(spark).count()


@pytest.fixture(scope="module")
def two_loads(db, spark):
    """Load the sample twice in a row; the tests below look at the result."""
    first = run_load(db, spark, "sample")
    second = run_load(db, spark, "sample")
    return first, second


def test_read_sample_matches_contract(spark, expected_rows):
    df = read_sample(spark)
    row = df.first().asDict()
    assert 0 < expected_rows <= 5000
    assert isinstance(row["timely"], bool) or row["timely"] is None
    assert isinstance(row["tags"], list)
    # No empty strings left (they became null) and states are upper-case.
    assert df.filter("state = '' OR sub_issue = '' OR company = ''").count() == 0
    assert df.filter("state <> upper(state)").count() == 0


def test_load_is_idempotent(db, two_loads, expected_rows):
    first, second = two_loads
    assert first["status"] == "success"
    assert first["inserted"] == expected_rows
    # Second run: every complaint already exists -> nothing inserted, no duplicates.
    assert second["inserted"] == 0
    assert second["matched"] == expected_rows
    assert db[COMPLAINTS].count_documents({}) == expected_rows


def test_documents_have_contract_shape(db, two_loads):
    doc = db[COMPLAINTS].find_one()
    assert isinstance(doc["date_received"], datetime)
    assert doc["product"] == "Debt collection"
    assert isinstance(doc["tags"], list)
    # Not stored as fields: id (it is _id), retired always-null columns, partitions, lineage.
    for field in ("complaint_id", "complaint_what_happened", "consumer_disputed", "year", "_source"):
        assert field not in doc
    assert doc["_meta"]["source"] == "sample"


def test_load_runs_recorded(db, two_loads, expected_rows):
    runs = list(db[LOAD_RUNS].find())
    assert len(runs) == 2
    assert all(r["status"] == "success" and r["rows_read"] == expected_rows for r in runs)
    assert all(r["finished_at"] >= r["started_at"] for r in runs)

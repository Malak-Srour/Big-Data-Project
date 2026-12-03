"""Tests for Z2: MongoDB indexes and schema validator (database/load_mongo.py).

They run against a separate database `cfpb_test`, which is dropped afterwards,
so the real `cfpb` database is never touched.
Run:  docker compose exec -T pipeline pytest -v tests/test_database_indexes.py
"""

from datetime import datetime

import pytest
from bson.int64 import Int64
from pymongo.errors import WriteError

from database import mongo_client
from database.load_mongo import COMPLAINTS, LOAD_RUNS, create_indexes

TEST_DB = "cfpb_test"


@pytest.fixture
def db():
    """Fresh, empty test database for each test; dropped at the end."""
    client = mongo_client.get_client()
    client.drop_database(TEST_DB)
    yield client[TEST_DB]
    client.drop_database(TEST_DB)
    client.close()


def valid_complaint(**overrides) -> dict:
    """A minimal document that follows the data contract."""
    doc = {
        "_id": Int64(1234567),
        "date_received": datetime(2024, 3, 15),
        "product": "Debt collection",
        "state": "TX",
        "timely": True,
        "tags": ["Older American"],
    }
    doc.update(overrides)
    return doc


def test_expected_indexes_exist(db):
    create_indexes(db)
    names = set(db[COMPLAINTS].index_information())
    assert {
        "_id_",
        "date_received_1",
        "state_1_date_received_1",
        "issue_1_sub_issue_1_date_received_1",
        "sub_product_1_date_received_1",
        "company_response_1_date_received_1",
        "company_1",
    } <= names
    assert "finished_at_-1" in db[LOAD_RUNS].index_information()


def test_create_indexes_is_idempotent(db):
    create_indexes(db)
    first = db[COMPLAINTS].index_information()
    create_indexes(db)  # second run must not fail or add anything
    assert db[COMPLAINTS].index_information() == first


def test_validator_accepts_valid_document(db):
    create_indexes(db)
    db[COMPLAINTS].insert_one(valid_complaint())
    db[COMPLAINTS].insert_one(valid_complaint(_id=Int64(2), state=None, timely=None))  # nulls OK
    assert db[COMPLAINTS].count_documents({}) == 2


@pytest.mark.parametrize(
    "bad_fields",
    [
        {"product": "Mortgage"},          # out of Option 4 scope
        {"state": "tx"},                  # must be upper-case
        {"timely": "Yes"},                # must be a boolean, not the raw string
        {"date_received": "2024-03-15"},  # must be a date, not a string
        {"processing_lag_days": -1},      # sent before received is quarantined by Spark
        {"year_month": "2024-3"},         # must be YYYY-MM
    ],
)
def test_validator_rejects_bad_document(db, bad_fields):
    create_indexes(db)
    with pytest.raises(WriteError):
        db[COMPLAINTS].insert_one(valid_complaint(**bad_fields))


def test_validator_requires_date_received(db):
    create_indexes(db)
    doc = valid_complaint()
    del doc["date_received"]
    with pytest.raises(WriteError):
        db[COMPLAINTS].insert_one(doc)


def test_validator_accepts_derived_fields_and_old_documents(db):
    create_indexes(db)
    db[COMPLAINTS].insert_one(valid_complaint(year_month="2024-03", processing_lag_days=0))
    db[COMPLAINTS].insert_one(valid_complaint(_id=Int64(2), year_month="2024-03", processing_lag_days=None))
    db[COMPLAINTS].insert_one(valid_complaint(_id=Int64(3)))  # loaded before the fields existed
    assert db[COMPLAINTS].count_documents({}) == 3

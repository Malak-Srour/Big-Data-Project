"""Tests for Z3: loading the development sample into MongoDB (database/load_mongo.py).

They use separate databases `cfpb_test` and `cfpb_test_sync` (dropped at the end),
never the real `cfpb`. The sync tests (deleting complaints that left the curated
layer) pretend the dev sample is the curated layer.
The `spark` fixture is the shared session from tests/conftest.py.
Run:  docker compose exec -T pipeline pytest -v tests/test_database_load.py
"""

from datetime import datetime

import pytest
from bson.int64 import Int64

from database import load_mongo, mongo_client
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
    # Derived by Spark and loaded as plain fields.
    assert doc["year_month"] == doc["date_received"].strftime("%Y-%m")
    assert doc["processing_lag_days"] is None or doc["processing_lag_days"] >= 0
    with_lag = db[COMPLAINTS].find_one({"processing_lag_days": {"$ne": None}})
    assert with_lag["processing_lag_days"] == (with_lag["date_sent_to_company"] - with_lag["date_received"]).days


def test_load_runs_recorded(db, two_loads, expected_rows):
    runs = list(db[LOAD_RUNS].find())
    assert len(runs) == 2
    assert all(r["status"] == "success" and r["rows_read"] == expected_rows for r in runs)
    assert all(r["finished_at"] >= r["started_at"] for r in runs)


# ---------------------------------------------------------------------------
# Sync: complaints that disappear from the curated layer are deleted
# ---------------------------------------------------------------------------
# These tests pretend the dev sample IS the curated layer: they replace
# read_curated (MinIO) by a function returning the sample (or part of it).
# They use their own database, dropped before and after every test.

SYNC_DB = "cfpb_test_sync"


@pytest.fixture()
def sync_db():
    client = mongo_client.get_client()
    client.drop_database(SYNC_DB)
    yield client[SYNC_DB]
    client.drop_database(SYNC_DB)
    client.close()


def fake_curated(monkeypatch, df):
    """Make run_load(..., "curated") read `df` instead of the real curated layer."""
    monkeypatch.setattr(load_mongo, "read_curated", lambda spark: df)


def ids_of(df) -> list[int]:
    return [r["complaint_id"] for r in df.select("complaint_id").collect()]


def test_sync_removes_complaints_missing_from_curated(sync_db, spark, monkeypatch):
    full = read_sample(spark)
    ids = sorted(ids_of(full))
    removed = ids[:5]  # 5 of ~5,000 rows (0.1%): below the default 1% limit
    fake_curated(monkeypatch, full)
    first = run_load(sync_db, spark, "curated")
    assert first["status"] == "success" and first["deleted"] == 0 and first["stale_found"] == 0

    fake_curated(monkeypatch, full.filter(~full.complaint_id.isin(removed)))
    second = run_load(sync_db, spark, "curated")
    assert second["status"] == "success"
    assert second["stale_found"] == 5 and second["deleted"] == 5
    assert sync_db[COMPLAINTS].count_documents({}) == len(ids) - 5
    assert sync_db[COMPLAINTS].count_documents({"_id": {"$in": removed}}) == 0
    # The counts are also recorded in load_runs.
    saved = sync_db[LOAD_RUNS].find_one({"_id": second["_id"]})
    assert saved["deleted"] == 5 and saved["stale_found"] == 5


def test_sync_safety_limit_blocks_large_delete(sync_db, spark, monkeypatch):
    full = read_sample(spark)
    total = full.count()
    fake_curated(monkeypatch, full)
    run_load(sync_db, spark, "curated")

    # A "broken read": only half of the rows come back -> 50% would be deleted.
    half = full.filter(full.complaint_id % 2 == 0)
    fake_curated(monkeypatch, half)
    run = run_load(sync_db, spark, "curated")
    assert run["status"] == "partial"
    assert run["stale_found"] == total - half.count()
    assert run["deleted"] == 0
    assert "LOAD_MAX_DELETE_SHARE" in run["message"]
    assert sync_db[COMPLAINTS].count_documents({}) == total  # nothing was deleted

    # With a higher limit the same load is allowed to delete them.
    monkeypatch.setenv("LOAD_MAX_DELETE_SHARE", "0.9")
    run = run_load(sync_db, spark, "curated")
    assert run["status"] == "success" and run["deleted"] == total - half.count()
    assert sync_db[COMPLAINTS].count_documents({}) == half.count()


def test_sample_load_never_deletes(sync_db, spark):
    first = run_load(sync_db, spark, "sample")
    # An extra complaint that is not in the sample (as if it came from an older load).
    extra = dict(sync_db[COMPLAINTS].find_one(), _id=Int64(999_999_999))
    extra["_meta"] = dict(extra["_meta"], load_run_id="older-run")
    sync_db[COMPLAINTS].insert_one(extra)

    second = run_load(sync_db, spark, "sample")
    assert second["status"] == "success"
    assert second["deleted"] == 0 and second["stale_found"] is None
    assert sync_db[COMPLAINTS].count_documents({}) == first["inserted"] + 1

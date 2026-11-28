"""Load the curated layer into MongoDB (serving layer) and create indexes.

Run:  docker compose exec pipeline python -m database.load_mongo                  (curated)
      docker compose exec pipeline python -m database.load_mongo --source sample  (dev sample)

Behaviour:
    1. Read the source: curated Parquet from MinIO (`read_curated`) or the dev
       sample cleaned with the Spark job's rules (`read_sample`).             (Z3 - done)
    2. Upsert into collection `complaints` with _id = complaint_id
       (idempotent: re-running a load never creates duplicates).              (Z3 - done)
    3. Create indexes and the schema validator (see `create_indexes`).        (Z2 - done)
    4. Record the load (counts, duration) in collection `load_runs`.          (Z3 - done)

The pre-aggregated dashboard collections (agg_*) are NOT built here: that is a
separate step of the daily batch, `python -m database.aggregates` (see that module).
`build_aggregates` below is only a thin wrapper around it.
Known limitation: the load only upserts. A complaint that disappears from the
curated layer is not deleted from MongoDB.

Document shape (collection `complaints`):
    {
      "_id": 1234567,                       # complaint_id
      "date_received": ISODate, "date_sent_to_company": ISODate,
      "product": "Debt collection", "sub_product": "...",
      "issue": "...", "sub_issue": "...",
      "company": "...", "state": "TX", "zip_code": "770XX",
      "company_response": "Closed with explanation", "company_public_response": "...",
      "timely": true, "submitted_via": "Web", "tags": ["Older American"],
      "_meta": {"source": "historical|api|sample", "spark_run_id": "...",
                "ingested_at": ISODate, "load_run_id": "...", "loaded_at": ISODate}
    }
"""

from __future__ import annotations

import argparse
import uuid
from datetime import date, datetime, timezone

from bson.int64 import Int64
from pymongo import ASCENDING, DESCENDING, IndexModel, ReplaceOne
from pymongo.database import Database
from pymongo.errors import BulkWriteError

from database.mongo_client import get_database

COMPLAINTS = "complaints"
LOAD_RUNS = "load_runs"

# ---------------------------------------------------------------------------
# Indexes on `complaints`
# ---------------------------------------------------------------------------
# Why these and not more: every index speeds up reads but slows down every write
# (each upsert must update all indexes). So we keep ONE index per access pattern
# of the questions in docs/questions.md, and nothing else.
#
# Rule used for compound indexes ("equality first, range last"):
#   the field we filter with "=" goes first (state, issue, ...),
#   date_received goes last because we filter it with a range (the analysis window,
#   docs/metrics.md rules R2/R3) and group it by month.
#
# Note: `_id` (= complaint_id) is indexed automatically by MongoDB and is unique,
# which is what makes the upserts in Z3 idempotent.
COMPLAINT_INDEXES = [
    # Q2, Q7 (monthly trends) + every question: all of them filter on the
    # analysis window (date_received between 2017-05-01 and month M-2).
    IndexModel([("date_received", ASCENDING)], name="date_received_1"),
    # Q4, Q5, Q7: counts / issue mix / timely rate per state, inside the window.
    # Also the dashboard's "state" filter.
    IndexModel(
        [("state", ASCENDING), ("date_received", ASCENDING)],
        name="state_1_date_received_1",
    ),
    # Q1, Q2, Q5, Q8: issue and sub-issue breakdowns. A query on `issue` alone can
    # also use this index (leftmost prefix), so no separate `issue` index is needed.
    IndexModel(
        [("issue", ASCENDING), ("sub_issue", ASCENDING), ("date_received", ASCENDING)],
        name="issue_1_sub_issue_1_date_received_1",
    ),
    # Q3: issue mix per type of debt. Also the dashboard's "sub-product" filter.
    IndexModel(
        [("sub_product", ASCENDING), ("date_received", ASCENDING)],
        name="sub_product_1_date_received_1",
    ),
    # Q6, Q8: response categories (and excluding "In progress", metrics.md M8).
    IndexModel(
        [("company_response", ASCENDING), ("date_received", ASCENDING)],
        name="company_response_1_date_received_1",
    ),
    # Dashboard drill-down only ("show the complaints for company X").
    # Not used for any ranking of companies (see fairness rules in questions.md).
    IndexModel([("company", ASCENDING)], name="company_1"),
]

# `load_runs`: the dashboard shows "data last loaded at ..." = newest run first.
LOAD_RUN_INDEXES = [
    IndexModel([("finished_at", DESCENDING)], name="finished_at_-1"),
]

# ---------------------------------------------------------------------------
# Schema validator on `complaints` ($jsonSchema)
# ---------------------------------------------------------------------------
# Catches bad loads early: MongoDB refuses a document that breaks these rules
# instead of silently storing it. Only the fields every metric depends on are
# required; the other fields only get a type check when they are present.
# "null" is allowed where the curated layer turns empty values into null
# (docs/metrics.md rule R4).
COMPLAINTS_VALIDATOR = {
    "$jsonSchema": {
        "bsonType": "object",
        "required": ["_id", "date_received", "product"],
        "properties": {
            "_id": {"bsonType": "long", "description": "complaint_id, unique"},
            "date_received": {"bsonType": "date"},
            "date_sent_to_company": {"bsonType": ["date", "null"]},
            "product": {"enum": ["Debt collection"], "description": "Option 4 scope only"},
            "sub_product": {"bsonType": ["string", "null"]},
            "issue": {"bsonType": ["string", "null"]},
            "sub_issue": {"bsonType": ["string", "null"]},
            "company": {"bsonType": ["string", "null"]},
            "state": {
                "bsonType": ["string", "null"],
                "pattern": "^[A-Z]{2}$",
                "description": "2-letter upper-case code",
            },
            "zip_code": {"bsonType": ["string", "null"]},
            "company_response": {"bsonType": ["string", "null"]},
            "company_public_response": {"bsonType": ["string", "null"]},
            "timely": {"bsonType": ["bool", "null"]},
            "submitted_via": {"bsonType": ["string", "null"]},
            "tags": {"bsonType": "array", "items": {"bsonType": "string"}},
        },
    }
}


def ensure_complaints_collection(db: Database) -> None:
    """Create `complaints` with the validator, or update the validator if it exists.

    Idempotent: running it again just re-applies the same rules.
    validationLevel "strict" checks every insert and update;
    validationAction "error" rejects invalid documents (instead of only logging them).
    """
    options = {
        "validator": COMPLAINTS_VALIDATOR,
        "validationLevel": "strict",
        "validationAction": "error",
    }
    if COMPLAINTS in db.list_collection_names():
        db.command("collMod", COMPLAINTS, **options)  # update rules in place
    else:
        db.create_collection(COMPLAINTS, **options)


def create_indexes(db: Database) -> dict[str, list[str]]:
    """Create the validator and all indexes. Safe to run any number of times.

    MongoDB's createIndexes does nothing when an index with the same name and keys
    already exists, so a second run changes nothing.
    Returns the index names per collection (handy for logs and tests).
    """
    ensure_complaints_collection(db)
    return {
        COMPLAINTS: db[COMPLAINTS].create_indexes(COMPLAINT_INDEXES),
        LOAD_RUNS: db[LOAD_RUNS].create_indexes(LOAD_RUN_INDEXES),
    }


# ---------------------------------------------------------------------------
# Z3 - Step 1: read the source into the data-contract shape (work plan §4.1)
# ---------------------------------------------------------------------------
# Two possible sources, both returning EXACTLY the curated contract columns:
#   curated - the real thing: Parquet written by the Spark job to MinIO (daily batch)
#   sample  - the dev sample CSV, cleaned in memory with the Spark job's own code
# We reuse processing.spark_job instead of writing our own cleaning, so the sample
# and the real data are cleaned by the same rules (and we only read, never edit, it).

SAMPLE_PATH = "tests/sample/sample.csv"
BATCH_SIZE = 1000


def read_sample(spark, path: str = SAMPLE_PATH):
    """Clean the sample CSV with the Spark job's rules; returns curated-shaped rows."""
    from pyspark.sql import functions as F

    from processing import spark_job

    raw = spark_job.read_historical(
        spark, path, run_id="sample", ingested_at=datetime.now(timezone.utc).isoformat()
    )
    # process() = filter Debt collection -> standardize -> validate -> dedupe -> curated.
    # It returns (standardized rows, quarantined rows, curated rows): we keep the curated.
    _, _, curated = spark_job.process([raw])
    return curated.withColumn("_source", F.lit("sample"))  # mark where these rows came from


def read_curated(spark):
    """Read the curated layer (Parquet) from MinIO: s3a://cfpb/curated/complaints."""
    from processing import spark_job

    return spark.read.parquet(f"{spark_job.DEFAULT_OUTPUT_BASE}/{spark_job.CURATED_PATH}")


# ---------------------------------------------------------------------------
# Z3 - Step 2: turn each row into a MongoDB document and upsert in batches
# ---------------------------------------------------------------------------

# Columns we do NOT store as fields in MongoDB:
#   complaint_id             - becomes _id instead
#   complaint_what_happened, consumer_consent_provided, consumer_disputed
#                            - CFPB no longer exports them (always null, data_dictionary.md)
#   _source, _run_id, _ingested_at - lineage, moved into the `_meta` sub-document
#   year, month              - Parquet partition folders, not data
NOT_LOADED = {
    "complaint_id",
    "complaint_what_happened", "consumer_consent_provided", "consumer_disputed",
    "_source", "_run_id", "_ingested_at",
    "year", "month",
}


def to_document(row: dict, run_id: str, loaded_at: datetime) -> dict:
    """Convert one Spark row (as a dict) into the MongoDB document shape."""
    doc = {"_id": Int64(row["complaint_id"])}  # Int64 -> stored as BSON "long" (validator)
    for key, value in row.items():
        if key in NOT_LOADED:
            continue
        # MongoDB stores datetimes, not plain dates -> midnight of that day.
        if isinstance(value, date) and not isinstance(value, datetime):
            value = datetime(value.year, value.month, value.day)
        doc[key] = value
    doc["_meta"] = {
        "source": row.get("_source"),               # historical | api | sample
        "spark_run_id": row.get("_run_id"),          # Spark job run that produced the row
        "ingested_at": row.get("_ingested_at"),
        "load_run_id": run_id,                       # this load (see collection load_runs)
        "loaded_at": loaded_at,
    }
    return doc


def load_complaints(db: Database, documents) -> dict:
    """Upsert documents into `complaints`, BATCH_SIZE at a time.

    ReplaceOne(..., upsert=True) means: "replace the complaint with this _id, or insert
    it if it does not exist yet". So loading the same data twice never creates
    duplicates (idempotent): the second run only matches, it inserts nothing.
    """
    stats = {"rows_read": 0, "inserted": 0, "matched": 0, "modified": 0, "rejected": 0}
    batch = []

    def flush():
        if not batch:
            return
        try:
            # ordered=False: one bad document does not stop the rest of the batch.
            result = db[COMPLAINTS].bulk_write(batch, ordered=False)
            details = result.bulk_api_result
        except BulkWriteError as exc:  # e.g. a document rejected by the validator
            details = exc.details
            stats["rejected"] += len(details["writeErrors"])
        stats["inserted"] += details["nUpserted"]
        stats["matched"] += details["nMatched"]
        stats["modified"] += details["nModified"]
        batch.clear()

    for doc in documents:
        stats["rows_read"] += 1
        batch.append(ReplaceOne({"_id": doc["_id"]}, doc, upsert=True))
        if len(batch) >= BATCH_SIZE:
            flush()
    flush()
    return stats


def build_aggregates(db) -> dict:
    """(Re)build the pre-aggregated dashboard collections: see database/aggregates.py."""
    from database.aggregates import build_aggregates as _build

    return _build(db)


# ---------------------------------------------------------------------------
# Z3 - Step 3: run the whole load and record it in `load_runs`
# ---------------------------------------------------------------------------

def run_load(db: Database, spark, source: str = "curated") -> dict:
    """Indexes -> read -> upsert -> write one `load_runs` document. Returns that document."""
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]
    started_at = datetime.now(timezone.utc)
    run = {"_id": run_id, "source": source, "started_at": started_at, "status": "running"}

    try:
        create_indexes(db)  # idempotent: cheap when they already exist
        df = read_sample(spark) if source == "sample" else read_curated(spark)
        # toLocalIterator() streams rows to Python partition by partition,
        # so the full dataset never has to fit in memory at once.
        documents = (to_document(r.asDict(), run_id, started_at) for r in df.toLocalIterator())
        run.update(load_complaints(db, documents))
        run["status"] = "success" if run["rejected"] == 0 else "partial"
    except Exception as exc:
        run.update(status="failed", error=f"{type(exc).__name__}: {exc}")
        raise
    finally:
        # Always record the run, even when it failed (useful for the dashboard and debugging).
        run["finished_at"] = datetime.now(timezone.utc)
        run["duration_s"] = round((run["finished_at"] - started_at).total_seconds(), 1)
        db[LOAD_RUNS].replace_one({"_id": run_id}, run, upsert=True)
    return run


def main(argv: list[str] | None = None) -> int:
    """Command line:
        python -m database.load_mongo                    (curated layer = the daily batch)
        python -m database.load_mongo --source sample    (development sample)

    The default is "curated" because the daily scheduler (ingestion/scheduler.py)
    calls this module without arguments after the Spark job.
    """
    parser = argparse.ArgumentParser(description="Load complaints into MongoDB")
    parser.add_argument("--source", choices=["curated", "sample"], default="curated")
    args = parser.parse_args(argv)

    from processing.spark_job import build_spark  # shared Spark session (work plan §4.3)

    # s3=True only for the curated layer (MinIO); the sample is a local file.
    spark = build_spark("cfpb-load-mongo", s3=(args.source == "curated"))
    try:
        run = run_load(get_database(), spark, args.source)
    finally:
        spark.stop()
    print(
        f"[load_mongo] {run['status']}: read {run['rows_read']}, inserted {run['inserted']}, "
        f"updated {run['modified']}, rejected {run['rejected']} in {run['duration_s']}s "
        f"(run {run['_id']})"
    )
    return 0 if run["status"] == "success" else 1


if __name__ == "__main__":
    raise SystemExit(main())

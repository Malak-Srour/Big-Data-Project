"""Load the curated layer into MongoDB (serving layer) and create indexes.

Owner: Zahraa (database lead).

Run:  docker compose exec pipeline python -m database.load_mongo --source sample

Behaviour:
    1. Read the source: the dev sample now (`read_sample`), curated Parquet
       from MinIO later (`read_curated`, after Malak's M4).                  (Z3 - done for sample)
    2. Upsert into collection `complaints` with _id = complaint_id
       (idempotent: re-running a load never creates duplicates).              (Z3 - done)
    3. Build pre-aggregated collections for the dashboard, e.g.               (Z4)
         - agg_sub_issue_monthly   (sub_issue x month counts)
         - agg_state               (counts per state, per-capita if population is added)
         - agg_company_response    (response category x timely x year)
    4. Create indexes and the schema validator (see `create_indexes`).        (Z2 - done)
    5. Record the load (counts, duration) in collection `load_runs`.          (Z3 - done)

Document shape (collection `complaints`):
    {
      "_id": 1234567,                       # complaint_id
      "date_received": ISODate, "date_sent_to_company": ISODate,
      "product": "Debt collection", "sub_product": "...",
      "issue": "...", "sub_issue": "...",
      "company": "...", "state": "TX", "zip_code": "770XX",
      "company_response": "Closed with explanation", "company_public_response": "...",
      "timely": true, "submitted_via": "Web", "tags": ["Older American"],
      "_meta": {"source": "historical|api", "run_id": "...", "loaded_at": ISODate}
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
# Today the source is the development sample (CSV). When Malak's curated layer is
# ready, only `read_curated()` changes: everything after it stays the same.

SAMPLE_PATH = "tests/sample/sample.csv"
BATCH_SIZE = 1000

# Columns that hold text: trimmed, and "" turned into null (metrics.md rule R4).
TEXT_COLUMNS = [
    "product", "sub_product", "issue", "sub_issue", "complaint_what_happened",
    "company_public_response", "company", "state", "zip_code", "tags",
    "consumer_consent_provided", "submitted_via", "company_response", "timely",
    "consumer_disputed",
]


def read_sample(spark, path: str = SAMPLE_PATH):
    """Read the sample CSV with Spark and return a DataFrame in the contract shape."""
    from pyspark.sql import functions as F

    from processing.schema import COLUMN_RENAMES, CSV_READ_OPTIONS, RAW_SCHEMA

    # 1. Read with the explicit schema (same options as Malak's Spark job).
    df = spark.read.options(**CSV_READ_OPTIONS).schema(RAW_SCHEMA).csv(path)

    # 2. Rename "Date received" -> date_received, etc.
    for raw_name, new_name in COLUMN_RENAMES.items():
        df = df.withColumnRenamed(raw_name, new_name)

    # 3. Trim text and turn empty strings into null.
    for col in TEXT_COLUMNS:
        trimmed = F.trim(F.col(col))
        df = df.withColumn(col, F.when(trimmed == "", None).otherwise(trimmed))

    # 4. Contract types: upper-case state, Yes/No -> boolean, tags -> array.
    df = (
        df.withColumn("state", F.upper("state"))
        .withColumn(
            "timely",
            F.when(F.col("timely") == "Yes", True)
            .when(F.col("timely") == "No", False)
            .otherwise(None),  # anything else (e.g. "N/A") -> unknown
        )
        .withColumn(
            "tags",  # "Older American, Servicemember" -> ["Older American", "Servicemember"]
            F.when(F.col("tags").isNull(), F.array().cast("array<string>"))
            .otherwise(F.split("tags", r"\s*,\s*")),
        )
    )

    # 5. Option 4 scope + lineage columns (same names as the curated layer).
    return (
        df.filter(F.col("product") == "Debt collection")
        .withColumn("_source", F.lit("sample"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def read_curated(spark):
    """TODO: read curated Parquet from MinIO once Malak's Spark job (M3/M4) is merged."""
    raise NotImplementedError("curated layer not available yet - use --source sample")


# ---------------------------------------------------------------------------
# Z3 - Step 2: turn each row into a MongoDB document and upsert in batches
# ---------------------------------------------------------------------------

# Columns we do NOT store in MongoDB:
#   complaint_what_happened - narrative text, no NLP in scope (keeps documents small)
#   complaint_id            - becomes _id instead
#   _source/_ingested_at    - moved into the `_meta` sub-document
NOT_LOADED = {"complaint_what_happened", "complaint_id", "_source", "_ingested_at"}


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
    doc["_meta"] = {"source": row.get("_source"), "run_id": run_id, "loaded_at": loaded_at}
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


def build_aggregates(db) -> None:
    """TODO (Z4): (re)build the pre-aggregated collections used by the dashboard."""
    raise NotImplementedError


# ---------------------------------------------------------------------------
# Z3 - Step 3: run the whole load and record it in `load_runs`
# ---------------------------------------------------------------------------

def run_load(db: Database, spark, source: str = "sample") -> dict:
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
        python -m database.load_mongo --source sample     (development sample)
        python -m database.load_mongo --source curated    (after Malak's M4)
    """
    parser = argparse.ArgumentParser(description="Load complaints into MongoDB")
    parser.add_argument("--source", choices=["sample", "curated"], default="sample")
    args = parser.parse_args(argv)

    from processing.spark_job import build_spark  # shared Spark session (work plan §4.3)

    spark = build_spark("cfpb-load-mongo")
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

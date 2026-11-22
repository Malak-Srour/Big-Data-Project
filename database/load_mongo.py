"""Load the curated layer into MongoDB (serving layer) and create indexes.

Owner: Zahraa (database lead).

Planned behaviour:
    1. Read curated Parquet from MinIO (curated/complaints/).                 (Z3)
    2. Upsert into collection `complaints` with _id = complaint_id
       (idempotent: re-running a load never creates duplicates).              (Z3)
    3. Build pre-aggregated collections for the dashboard, e.g.               (Z4)
         - agg_sub_issue_monthly   (sub_issue x month counts)
         - agg_state               (counts per state, per-capita if population is added)
         - agg_company_response    (response category x timely x year)
    4. Create indexes and the schema validator (see `create_indexes`).        (Z2 - done)
    5. Record the load (counts, duration) in collection `load_runs`.          (Z3)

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

from pymongo import ASCENDING, DESCENDING, IndexModel
from pymongo.database import Database

# from database.mongo_client import get_database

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


def load_complaints(db, records) -> dict:
    """TODO (Z3): bulk upsert records (batched ReplaceOne with upsert=True); return counts."""
    raise NotImplementedError


def build_aggregates(db) -> None:
    """TODO (Z4): (re)build the pre-aggregated collections used by the dashboard."""
    raise NotImplementedError


def main() -> int:
    raise NotImplementedError("load_mongo is not implemented yet (see Roadmap)")


if __name__ == "__main__":
    raise SystemExit(main())

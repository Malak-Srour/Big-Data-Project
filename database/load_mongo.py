"""Load the curated layer into MongoDB (serving layer) and create indexes.

Owner: Zahraa (database lead).

Planned behaviour (NOT implemented yet):
    1. Read curated Parquet from MinIO (curated/complaints/).
    2. Upsert into collection `complaints` with _id = complaint_id
       (idempotent: re-running a load never creates duplicates).
    3. Build pre-aggregated collections for the dashboard, e.g.
         - agg_sub_issue_monthly   (sub_issue x month counts)
         - agg_state               (counts per state, per-capita if population is added)
         - agg_company_response    (response category x timely x year)
    4. Create indexes (see `create_indexes`).
    5. Record the load (counts, duration) in collection `load_runs`.

Planned document shape (collection `complaints`):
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

# from database.mongo_client import get_database


def create_indexes(db) -> None:
    """TODO: indexes for the dashboard queries, e.g.
    (date_received), (state, date_received), (sub_issue, date_received),
    (company_response, date_received), (company)."""
    raise NotImplementedError


def load_complaints(db, records) -> dict:
    """TODO: bulk upsert records (batched ReplaceOne with upsert=True); return counts."""
    raise NotImplementedError


def build_aggregates(db) -> None:
    """TODO: (re)build the pre-aggregated collections used by the dashboard."""
    raise NotImplementedError


def main() -> int:
    raise NotImplementedError("load_mongo is not implemented yet (see Roadmap)")


if __name__ == "__main__":
    raise SystemExit(main())

"""Scheduled incremental collector using the CFPB Consumer Complaint Database API.

Owner: Malak (data acquisition lead).

API docs:        https://cfpb.github.io/api/ccdb/api.html
Field reference: https://cfpb.github.io/api/ccdb/fields.html

Planned behaviour (NOT implemented yet):
    1. Read the high-water mark from  state/high_water_mark.json  (last "date_received" loaded).
    2. Query the API for product="Debt collection" and date_received_min = high-water mark
       (re-read an overlap window of a few days: complaints can be published late).
    3. Page through results (size / frm or search_after), with retries + backoff on 429/5xx.
    4. Save every response page unchanged as JSON to
           raw/api/ingest_date=YYYY-MM-DD/run_id=<id>/page_<n>.json
    5. Write a run log (start, end, pages, records, errors) to state/run_logs/.
    6. Advance the high-water mark ONLY if the run succeeded.

Scheduling: batch only (no streaming). Planned options - a cron entry / loop in the
pipeline container, or `make collect` run daily. Overlap + deduplication on
"Complaint ID" in Spark makes re-runs safe (idempotent).
"""

from __future__ import annotations

import os

API_URL = os.getenv(
    "CFPB_API_URL",
    "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/",
)
PRODUCT = os.getenv("CFPB_PRODUCT", "Debt collection")


def read_high_water_mark() -> str | None:
    """TODO: return the last loaded date (ISO string) from state/, or None on first run."""
    raise NotImplementedError


def fetch_page(params: dict) -> dict:
    """TODO: GET one page from the API with timeout, retries and backoff."""
    raise NotImplementedError


def collect(since: str | None) -> dict:
    """TODO: page through all results since `since`, store each page in raw/api/, return stats."""
    raise NotImplementedError


def main() -> int:
    """TODO: high-water mark -> collect -> run log -> advance high-water mark."""
    raise NotImplementedError("api_collector is not implemented yet (see Roadmap)")


if __name__ == "__main__":
    raise SystemExit(main())

"""Historical (one-off) load of the full CFPB complaints file into the raw layer.

Owner: Malak (data acquisition lead).

Goal: land an untouched copy of the full history in MinIO so every later step is
reproducible from the raw layer, without re-downloading.

    https://files.consumerfinance.gov/ccdb/complaints.csv.zip  ->  cfpb/raw/historical/...

Planned behaviour (NOT implemented yet):
    1. Download the ZIP in streaming mode to a temp file (it is large - never load it in memory).
    2. Record source URL, HTTP Last-Modified/ETag, size, SHA-256 and download time.
    3. Upload unchanged to   raw/historical/ingest_date=YYYY-MM-DD/complaints.csv.zip
    4. Write a run-log record to  state/run_logs/historical_<run_id>.json
    5. Write the high-water mark (max "Date received") to  state/high_water_mark.json
       so the API collector knows where to continue.
    6. Idempotent: if an object with the same SHA-256 already exists, skip the upload.

Filtering to Product == "Debt collection" happens in Spark (processing/spark_job.py),
NOT here: the raw layer keeps the source exactly as published.
"""

from __future__ import annotations

# from ingestion.common.minio_client import get_client, upload_file


def download_zip(url: str, dest_path: str) -> dict:
    """TODO: stream `url` to `dest_path`; return metadata (size, sha256, etag, last_modified)."""
    raise NotImplementedError


def upload_to_raw(local_path: str, metadata: dict) -> str:
    """TODO: upload to raw/historical/ingest_date=.../ and return the object name."""
    raise NotImplementedError


def write_run_log(run_id: str, status: str, details: dict) -> None:
    """TODO: write a JSON run log to state/run_logs/."""
    raise NotImplementedError


def main() -> int:
    """TODO: orchestrate download -> upload -> run log -> high-water mark."""
    raise NotImplementedError("historical_load is not implemented yet (see Roadmap)")


if __name__ == "__main__":
    raise SystemExit(main())

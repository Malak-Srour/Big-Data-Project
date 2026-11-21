# ingestion/

**Purpose:** get CFPB complaint data into the MinIO **raw layer**, unchanged, with run logs.
**Owner:** Malak (data acquisition lead)

| File | Status | What it does |
|---|---|---|
| `common/minio_client.py` | ✅ working | MinIO helper: connect, create bucket, upload (file/bytes), download, list |
| `make_sample.py` | ✅ working | Streams the full CFPB ZIP (or a local ZIP/CSV) and writes the first 5,000 `Debt collection` rows to `tests/sample/sample.csv` |
| `make_synthetic_sample.py` | ✅ working | Offline fallback: deterministic **synthetic** sample with the exact CFPB columns (fictitious companies) |
| `historical_load.py` | 🚧 placeholder | One-off load of `complaints.csv.zip` into `cfpb/raw/historical/` |
| `api_collector.py` | 🚧 placeholder | Scheduled incremental pulls from the CFPB API into `cfpb/raw/api/`, driven by a high-water mark in `cfpb/state/` |

Rules for this layer:
- The raw layer stores source data **exactly as received** (no filtering, no cleaning).
- Every run writes a run log to `cfpb/state/run_logs/`.
- Re-running a step must be safe (idempotent).

Run inside the pipeline container (`make shell`), e.g. `python ingestion/make_sample.py`.

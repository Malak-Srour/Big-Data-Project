# processing/

**Purpose:** turn the raw layer into a clean, typed, deduplicated **curated layer** with PySpark,
and route bad rows to **quarantine** with a data-quality report.
**Owner:** Malak (data engineering lead)

| File | Status | What it does |
|---|---|---|
| `schema.py` | ✅ ready | Explicit `StructType` for the 18 CFPB CSV columns (`RAW_SCHEMA`), CSV read options, and the CSV-header → snake_case mapping |
| `spark_job.py` | 🚧 placeholder | raw → filter `Debt collection` → standardise → validate → dedupe on Complaint ID → `curated/` (Parquet) + `quarantine/` + `quality/` |

Spark runs in **local mode** inside the `pipeline` container (Java 17 + PySpark 3.5.9).
No cluster, no streaming.

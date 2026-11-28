# processing/

**Purpose:** turn the raw layer into a clean, typed, deduplicated **curated layer** with PySpark,
and route bad rows to **quarantine** with a data-quality report.

| File | Status | What it does |
|---|---|---|
| `schema.py` | ✅ working | Explicit schemas: the 15 CFPB CSV columns (`RAW_SCHEMA`, header names checked), the API page layout, the curated contract (`CURATED_SCHEMA`), CSV-header → snake_case names, valid state codes |
| `transform.py` | ✅ working | Pure DataFrame functions: read CSV / API pages into common columns, lineage, product filter, standardise (trim, "" → null, Yes/No → bool, tags → list), validation rules, dedupe on `complaint_id`, curated columns + `year`/`month` |
| `quality.py` | ✅ working | Builds the data-quality report (rows in / quarantined / curated, reasons, duplicates, null rate per column) and the 5% quality-gate limit |
| `spark_job.py` | ✅ working | The job: newest raw snapshot + all API pages → `curated/complaints/` (Parquet), `quarantine/run_id=<id>/`, `quality/run_id=<id>.json`, run log. Fails the quality gate above 5% quarantined (curated left unchanged, exit 3) |

```bash
make process          # = docker compose exec -T pipeline python -m processing.spark_job
make process-sample   # dev run on tests/sample/sample.csv; overwrites the curated layer in MinIO
docker compose exec -T pipeline python -m processing.spark_job --sample --output-base data/local_run   # no MinIO
```

How it works:

- **Full recompute** from the raw layer on every run: the newest `raw/historical/` snapshot
  (downloaded and unzipped to `/tmp/cfpb_stage/<sha256>/`, because Spark cannot read inside a
  ZIP) plus every `raw/api/` page. Same raw → same curated (idempotent).
- **Dedupe** on `complaint_id`: the most recently ingested version wins, API before
  historical on ties.
- **Validation rules** (reason codes): `malformed_row`, `missing_complaint_id`,
  `missing_date_received`, `sent_before_received`, `unknown_state`.
- Last real run (laptop, local mode): 1,243,359 Debt collection rows → 1,241,453 curated,
  1,906 quarantined (0.15%: 1,754 `sent_before_received`, 152 `unknown_state`), 725 s.

Spark runs in **local mode** inside the `pipeline` container (Java 17 + PySpark 3.5.9,
`SPARK_DRIVER_MEMORY`, default 2g). No cluster, no streaming.
Known limitation: old unzipped snapshots in `/tmp/cfpb_stage` are not deleted.

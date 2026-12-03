# processing/

**Purpose:** turn the raw layer into a clean, typed, deduplicated **curated layer** with PySpark,
and route bad rows to **quarantine** with a data-quality report.

| File | Status | What it does |
|---|---|---|
| `schema.py` | ✅ working | Explicit schemas: the 15 CFPB CSV columns (`RAW_SCHEMA`, header names checked), the API page layout, the curated contract (`CURATED_SCHEMA`), CSV-header → snake_case names, valid state codes |
| `transform.py` | ✅ working | Pure DataFrame functions: read CSV / API pages into common columns, lineage, product filter, standardise (trim, "" → null, Yes/No → bool, tags → list), validation rules, dedupe on `complaint_id`, curated columns + derived `year_month` / `processing_lag_days` + `year`/`month` partitions, the monthly cube (`monthly_cube`) |
| `quality.py` | ✅ working | Builds the data-quality report (rows in / quarantined / curated, reasons, duplicates, null rate per column, processing-lag summary, cube row count and reconciliation) and the 5% quality-gate limit |
| `spark_job.py` | ✅ working | The job: newest raw snapshot + all API pages → `curated/complaints/` (Parquet), `aggregates/monthly_cube/` (Parquet), `quarantine/run_id=<id>/`, `quality/run_id=<id>.json`, run log. Fails the quality gate above 5% quarantined or when the cube does not add up (curated and cube left unchanged, exit 4) |

```bash
make process          # = docker compose exec -T pipeline python -m processing.spark_job
make process-sample   # dev run on tests/sample/sample.csv -> data/local_run/ (MinIO untouched)
# = docker compose exec -T pipeline python -m processing.spark_job --sample --no-api --output-base data/local_run
```

`--sample` without `--output-base` is **refused** (exit 2, with the reason): it would replace
the real curated layer in MinIO with 5,000 rows. `--allow-overwrite-curated` allows it on purpose.

Exit codes: `0` success, `2` refused arguments, `4` quality gate failed (curated left
unchanged; the scheduler records `quality_gate_failed` and stops the run), `1` any other error.
Settings (`config/.env.example`): `SPARK_DRIVER_MEMORY` (2g), `SPARK_SHUFFLE_PARTITIONS` (8),
`SPARK_STAGE_DIR` (`/tmp/cfpb_stage`).

How it works:

- **Full recompute** from the raw layer on every run: the newest `raw/historical/` snapshot
  (newest `ingest_date=` folder, then newest upload time, so a second file of the same day
  wins) plus every `raw/api/` page. Same raw → same curated (idempotent).
- **Staging:** the snapshot is downloaded and unzipped to `SPARK_STAGE_DIR/<sha256>/`
  (default `/tmp/cfpb_stage`), because Spark cannot read inside a ZIP. The folder is reused
  while the snapshot is unchanged; the older `<sha256>` folders (several GB each) are deleted
  right after, and listed in the output. A failed delete is only logged.
- **Dedupe** on `complaint_id`: the most recently ingested version wins, API before
  historical on ties.
- **Derived fields:** `year_month` (`"YYYY-MM"` of `date_received`) and
  `processing_lag_days` = days from `date_received` to `date_sent_to_company`: the CFPB
  **routing** lag, not the company's resolution time (null without a sent date).
- **Monthly cube:** after the gate passed, Spark sums the curated rows per `year_month`,
  `state`, `issue`, `sub_product`, `submitted_via` (complaints, timely, one count per
  response category, lag sum/count) and writes one Parquet file to
  `<output-base>/aggregates/monthly_cube/` (a sample run with `--output-base` writes it
  there, not to MinIO). `database/aggregates.py` loads it into MongoDB `agg_cube_monthly`.
  The quality report checks that its `complaints` add up to the curated rows.
- **Validation rules** (reason codes): `malformed_row`, `missing_complaint_id`,
  `missing_date_received`, `sent_before_received`, `unknown_state`.
- Real runs (laptop, local mode): 2026-11-22: 1,243,359 Debt collection rows → 1,241,453
  curated, 1,906 quarantined (0.15%: 1,754 `sent_before_received`, 152 `unknown_state`), 725 s.
  2026-11-28: 1,248,220 → 1,246,312 curated, 1,908 quarantined (0.15%: 1,754 + 154), 1,299 s.

Spark runs in **local mode** inside the `pipeline` container (Java 17 + PySpark 3.5.9,
`SPARK_DRIVER_MEMORY`, default 2g). No cluster, no streaming.
Known limitation: `curated/` and `aggregates/monthly_cube/` are overwritten in place (not an atomic swap), so a crash during
the final write can leave it incomplete until the next good run.

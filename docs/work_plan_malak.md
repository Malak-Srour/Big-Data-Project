# Work plan – Malak

**Roles:** Data acquisition lead · Data engineering lead
**Teammate:** Zahraa (database + analytics + visualisation/delivery) – see [`work_plan_zahraa.md`](work_plan_zahraa.md)

This file tells you what is already done, what you own, the order to work in, and
ready-to-use prompts for an AI assistant. Both work plans use the same layout, so each of
us can see what the other is doing.

---

## 1. Where the project stands

**Done (first commit):**
- Repository structure, `docker-compose.yml` with 5 services (MinIO, minio-init, MongoDB,
  pipeline, dashboard), `Makefile`, pinned requirements.
- Working helpers: `ingestion/common/minio_client.py` (yours) and
  `database/mongo_client.py` (Zahraa's).
- Spark schema for the CFPB CSV: `processing/schema.py` (`RAW_SCHEMA`, `CSV_READ_OPTIONS`,
  `COLUMN_RENAMES`).
- `ingestion/make_sample.py` (streams the real ZIP) and `ingestion/make_synthetic_sample.py`.
- Smoke tests: `tests/test_smoke.py`.

**Not done yet / known issues:**
- **The Docker stack has not been tested yet.** Your C: drive was full (≈700 MB free),
  Docker's disk went read-only, and the pipeline image build failed. → Task M0.
- `tests/sample/sample.csv` is **synthetic**: `files.consumerfinance.gov` returned HTTP 403
  to scripts on your network. → Task M1.
- MinIO note: the official `minio/minio` images no longer exist. We use `pgsty/minio` /
  `pgsty/mc` (same open-source code, pinned). Don't switch to Bitnami.
- All pipeline files (`historical_load.py`, `api_collector.py`, `spark_job.py`) are placeholders.

---

## 2. What you own and what you don't

| You own (create/edit freely) | Zahraa owns (ask first) | Shared (change via PR, both review) |
|---|---|---|
| `ingestion/` | `database/` | `docker-compose.yml`, `Dockerfile`, `Makefile` |
| `processing/` | `analytics/` | `requirements-*.txt`, `config/` |
| | `dashboard/` | `tests/test_smoke.py`, `tests/conftest.py`, `tests/sample/` |
| | `docs/questions.md`, `docs/metrics.md`, `docs/architecture.md`, root `README.md` | `docs/data_dictionary.md` (it holds the contract, §4) |
| `docs/contribution_log_malak.md`, `docs/work_plan_malak.md` | `docs/contribution_log_zahraa.md`, `docs/work_plan_zahraa.md` | |
| your test files: `tests/test_ingestion_*.py`, `tests/test_processing_*.py` | `tests/test_database_*.py`, `tests/test_dashboard_*.py` | |

Zahraa will import `processing.schema` and `processing.spark_job.build_spark()`. Treat
their names and signatures as a public API: if you change them, tell her in the PR.

---

## 3. How we work on GitHub

1. **Never commit directly to `main`.** Branch: `git switch main && git pull && git switch -c malak/<short-topic>`.
2. Small commits with folder prefixes: `ingestion: add retry with backoff to API collector`.
3. Run `make test` before every PR; all tests must pass.
4. PR into `main`, Zahraa reviews, merge after approval. You review her PRs too.
5. Never commit `.env`, `data/`, ZIPs, or CSVs other than `tests/sample/` (no `git add -f`).
   The full dataset lives in MinIO and in your local `data/` folder only.
6. Log each session in `docs/contribution_log_malak.md`.
7. No new library, service or container without agreement; pin exact versions.

---

## 4. The contract between our two halves (do not change alone)

You **produce** this data; Zahraa **consumes** it. Any change needs a PR updating
`docs/data_dictionary.md`, approved by both. (Identical to §4 in Zahraa's plan.)

**4.1 Curated dataset (you → Zahraa)**
- Location: MinIO `cfpb/curated/complaints/` as Parquet, partitioned by `year`/`month`.
- One row per complaint (deduplicated on `complaint_id`), `product = "Debt collection"` only.
- Columns (snake_case, from `processing/schema.py` → `COLUMN_RENAMES`):

| Column | Type | Notes |
|---|---|---|
| `complaint_id` | long | unique, never null → becomes Mongo `_id` |
| `date_received`, `date_sent_to_company` | date | |
| `product`, `sub_product`, `issue`, `sub_issue` | string | null when empty |
| `company`, `state`, `zip_code` | string | `state` = 2-letter upper-case code |
| `company_response`, `company_public_response` | string | |
| `timely` | boolean | from "Yes"/"No" |
| `consumer_disputed`, `consumer_consent_provided`, `submitted_via` | string | |
| `tags` | array&lt;string&gt; | e.g. `["Older American"]`, empty array if none |
| `complaint_what_happened` | string | narrative; kept in curated, not loaded into Mongo (no NLP) |
| `_source` | string | `"historical"` or `"api"` |
| `_run_id`, `_ingested_at` | string, timestamp | lineage |

- Data quality output: `cfpb/quality/run_id=<id>.json`. State: `cfpb/state/`
  (`high_water_mark.json`, `run_logs/`). Zahraa may read these for the dashboard.

**4.2 Serving layer (Zahraa owns it)**
- Database `cfpb`: `complaints` (`_id` = `complaint_id`), `agg_*` collections, `load_runs`.
  You don't write to MongoDB; Zahraa's loader does.

**4.3 Shared Spark session (you provide it)**
- `processing.spark_job.build_spark()` returns a local SparkSession that can read and
  write `s3a://cfpb/...` on MinIO. Zahraa's loader uses it, so deliver it early (M3).

---

## 5. Your tasks, in order

### M0 · Unblock Docker and verify the stack ⚠️ do this first
- Free at least 15 GB on C:, restart Docker Desktop, then optionally `docker builder prune`.
- Run: `make up` → all services healthy (`make ps`) → MinIO console shows bucket `cfpb` with
  5 prefixes → `make test` passes → dashboard shows 🟢 → `docker compose stop mongodb`
  shows the friendly 🔴 message → `docker compose start mongodb`.
- **Done when:** everything above works. Fix and push anything that doesn't
  (branch `malak/fix-setup`). Tell Zahraa it's safe to start Z0.

> **Prompt (M0):**
> *[context block]* I'm verifying the Docker Compose stack of this repo for the first
> time. Here is the output of `docker compose ps` and the failing logs: *[paste]*. Help
> me find the cause and the smallest fix. Do not change pinned versions unless the
> version itself is the problem, and explain why.

### M1 · Replace the synthetic sample with real data
- Download `https://files.consumerfinance.gov/ccdb/complaints.csv.zip` **in your browser**
  into `data/` (git-ignored), then `make sample ZIP=data/complaints.csv.zip`.
- Update the "SYNTHETIC" notes in `README.md`, `docs/data_dictionary.md`, `tests/README.md`
  (README is Zahraa's, so mention it in the PR).
- **Done when:** `make test` passes on real rows and the PR says "sample is now real data".
  Tell Zahraa (her loader tests run on it).

### M2 · Historical load → raw layer
- File: `ingestion/historical_load.py`.
- Why: the raw layer is the single source of truth. Everything downstream can be rebuilt from it.
- **Done when:** the ZIP is in `cfpb/raw/historical/ingest_date=YYYY-MM-DD/` unchanged,
  with a SHA-256 in the run log (`cfpb/state/run_logs/`), the initial
  `state/high_water_mark.json` is written, and re-running skips an identical file.
  Supports a local path (`data/complaints.csv.zip`) because the URL may be blocked (403).

> **Prompt (M2):**
> *[context block]* Implement `ingestion/historical_load.py` (the docstring describes
> the plan). Accept either the CFPB URL or a local ZIP path. Stream to a temp file (the
> file is large, never load it in memory), compute SHA-256, upload unchanged with
> `ingestion/common/minio_client.py` to
> `raw/historical/ingest_date=<today>/complaints.csv.zip`, skip if an object with the
> same hash exists, and write a JSON run log to `state/run_logs/`. The high-water mark is
> the max `Date received` for Product == "Debt collection" (compute it in a streaming
> pass with the csv module). Write pytest tests with a tiny ZIP made from
> `tests/sample/sample.csv`. Keep it simple and commented; I must explain it in a demo.

### M3 · Spark session with MinIO (s3a) access – Zahraa depends on this
- File: `processing/spark_job.py` → `build_spark()`; possibly `Dockerfile` (shared).
- Why: Spark needs the `hadoop-aws` package to read `s3a://`. Downloading it at every run
  is slow and fails offline, so baking the JARs into the image is better (PR, pinned versions).
- **Done when:** a test writes a small DataFrame to `s3a://cfpb/curated/_smoke/` and
  reads it back.

> **Prompt (M3):**
> *[context block]* Implement `build_spark()` in `processing/spark_job.py` for PySpark
> 3.5.9 (Hadoop 3.3.4 client) in local mode, reading/writing MinIO through s3a:
> endpoint from `MINIO_ENDPOINT`, keys from `MINIO_ROOT_USER`/`MINIO_ROOT_PASSWORD`,
> path-style access, no SSL. Tell me which exact `hadoop-aws` and `aws-java-sdk-bundle`
> versions match Spark 3.5.9, and show how to download those JARs into the image in the
> `Dockerfile` (pinned, checksum if possible) instead of `spark.jars.packages`. Add a
> pytest that writes and reads back a tiny Parquet file under `curated/_smoke/`.

### M4 · Spark job: raw → curated + quarantine + quality
- Files: `processing/spark_job.py`, `processing/schema.py` (add `CURATED_SCHEMA`),
  `processing/quality.py` (new), `tests/test_processing_*.py`.
- **Done when:** output follows the contract in §4.1 exactly; invalid rows are in
  `cfpb/quarantine/run_id=<id>/` with a `reason` column; a JSON quality report in
  `cfpb/quality/`; re-running gives the same curated row count (idempotent); unit tests
  cover each validation rule and dedupe on small hand-made DataFrames.

> **Prompt (M4):**
> *[context block]* Implement `processing/spark_job.py` following its docstring. Input:
> raw CSV via `RAW_SCHEMA`/`CSV_READ_OPTIONS` (and later raw API JSON). Output must match
> this contract exactly: *[paste §4.1]*. Steps: filter Product == "Debt collection",
> rename with `COLUMN_RENAMES`, trim + empty→null, upper-case state, Yes/No→boolean,
> split tags into an array, add `_source`, `_run_id`, `_ingested_at`. Validation rules
> (each failing row goes to quarantine with a `reason`): missing complaint_id, missing
> or unparseable date_received, date_sent_to_company < date_received, unknown state
> code. Dedupe on complaint_id keeping the latest `_ingested_at`. Write Parquet
> partitioned by year/month, and a JSON quality report (rows in/out, null rates per
> column, duplicates removed, quarantined by reason). Split it into small pure functions
> I can unit-test with tiny DataFrames, and write those tests.

### M5 · API collector (incremental) + run logs
- File: `ingestion/api_collector.py`, `tests/test_ingestion_api.py`.
- **Done when:** it reads the high-water mark, queries the CFPB API for
  `product=Debt collection` from (mark − overlap days), stores each page unchanged in
  `raw/api/ingest_date=.../run_id=.../page_N.json`, retries 429/5xx with backoff, writes a
  run log, and advances the mark only on success. Tests mock HTTP (no real calls in CI).
- Check first: does the API also return 403 from your network? If so, record that, and
  test with saved example responses.

> **Prompt (M5):**
> *[context block]* Implement `ingestion/api_collector.py` following its docstring, using
> `requests`. API docs: https://cfpb.github.io/api/ccdb/api.html. Filter
> `product=Debt collection`, `date_received_min` = high-water mark minus a 3-day overlap,
> paginate until no more results, timeout + retries with exponential backoff on
> 429/5xx, and an honest User-Agent naming the project. Save every raw response page to
> MinIO unchanged, write a run log, and advance `state/high_water_mark.json` only if the
> whole run succeeded. Make API field names map onto the same snake_case columns as
> `COLUMN_RENAMES`. Write pytest tests that mock HTTP responses (no network).

### M6 · Scheduling (batch, not streaming)
- Files: `ingestion/scheduler.py` (new) or a cron setup in the pipeline container;
  `Makefile` targets (shared → PR): `make ingest`, `make collect`, `make process`, `make pipeline`.
- **Done when:** the collector + Spark job run automatically once a day, each run is
  visible in `state/run_logs/`, and a failed run doesn't advance the high-water mark.

> **Prompt (M6):**
> *[context block]* Propose the simplest reliable way to run the incremental pipeline
> (api_collector → spark_job → Zahraa's load_mongo) once a day inside our Docker Compose
> setup, without Airflow or any new service unless you justify it. Compare (a) a Python
> loop with `time.sleep` in a dedicated compose service, and (b) cron in the pipeline
> container. Pick one, implement it, and add Makefile targets to run each step manually.

### M7 · Tests and end-to-end run (with Zahraa)
- `tests/test_end_to_end.py`: sample → raw → curated → Mongo → query returns expected counts.
- Full run on the real dataset; record row counts, duration and quality results for the report.
- **Done when:** the end-to-end test passes in `make test` and the full-run numbers are in `docs/`.

---

## 6. Things you can add (in scope; agree in an issue first)

- **Data-freshness file** `cfpb/state/last_success.json` that the dashboard can display.
- **Quality thresholds:** fail the run (don't publish curated) if, e.g., more than 5% of
  rows are quarantined.
- **Raw-layer manifest:** list of raw objects with hash, size and row count per run.
- **Performance notes** for the report: Spark run time on the full file, partition counts.

**Out of scope (don't build):** streaming, machine learning, NLP on narratives, a Spark
cluster, cloud deployment, changing the contract columns without a joint PR.

---

## 7. Context block: paste this at the start of every AI-assistant session

```text
Project: "Public Banking Complaints Data Platform", university course Big Data
Frameworks (020IABDM2), Option 4: CFPB Consumer Complaint Database, Product = "Debt collection".
Analytical focus: sub-issue breakdown, state variation, company response categories.
Architecture: Python collector -> MinIO (bucket "cfpb": raw/ curated/ quarantine/ quality/ state/)
-> PySpark 3.5.9 local mode (curated layer + quality) -> MongoDB 7.0 (serving) -> Streamlit 1.66.
Everything runs in Docker Compose. Python 3.11, Java 17. Package versions are pinned in requirements-*.txt.
Scope: batch + scheduled incremental ingestion only. NO streaming, NO machine learning, NO NLP.
Conventions: settings come from environment variables (.env, see config/.env.example);
MinIO access only via ingestion/common/minio_client.py; column names from processing/schema.py.
The raw layer stores source data unchanged; every run writes a run log to state/run_logs/;
every step must be idempotent (safe to re-run).
I am Malak. I own ingestion/ and processing/. Only change files in my folders.
Do not add new libraries, services or containers without asking me first, and explain why.
Keep the code simple, commented and testable with pytest. I must be able to explain it in a demo.
```

---

## 8. Hand-offs with Zahraa

| What | From → To | Needed for |
|---|---|---|
| Stack verified (M0) | you → Zahraa | Her Z0 setup |
| Real sample (M1) | you → Zahraa | Her loader tests on realistic data |
| `build_spark()` with MinIO access (M3) | you → Zahraa | Her loader reading curated data |
| Curated Parquet following §4.1 + quality reports (M4) | you → Zahraa | Real loads, analysis, data-quality panel |
| Final question list (Z1) | Zahraa → you | Check the columns she needs are kept and clean |
| Mongo loader + aggregates (Z3/Z4) | Zahraa → you | End-to-end test and full run (M7) |

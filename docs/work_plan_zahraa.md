# Work plan – Zahraa

**Roles:** Database lead · Analytics lead · Visualisation and delivery lead
**Teammate:** Malak (data acquisition + data engineering) – see [`work_plan_malak.md`](work_plan_malak.md)

This file tells you what is already done, what you own, the order to work in, and
ready-to-use prompts for an AI assistant. Both work plans use the same layout, so each of
us can see what the other is doing. If something here is unclear or seems wrong, open a
GitHub issue or message Malak **before** building around it.

---

## 1. Where the project stands

**Done (first commit, by Malak):**
- Repository structure, `docker-compose.yml` with 5 services (MinIO, minio-init, MongoDB,
  pipeline, dashboard), `Makefile`, pinned requirements.
- Working helpers: `database/mongo_client.py` (yours from now on) and
  `ingestion/common/minio_client.py`.
- Minimal dashboard `dashboard/app.py`: title, MongoDB status, limitations note.
- Spark schema for the CFPB CSV: `processing/schema.py`.
- Smoke tests: `tests/test_smoke.py`.
- Development sample `tests/sample/sample.csv` (5,000 Debt collection rows).
- Doc skeletons in `docs/`, notebook skeleton in `analytics/`.

**Not done yet / known issues:**
- The Docker stack has **not yet been fully tested** (Malak's PC ran out of disk space).
  If `make up` or `make test` fails on your machine, tell Malak: that's task M0 in her plan.
- `tests/sample/sample.csv` is currently **synthetic** (realistic columns and categories,
  fictitious companies). Malak will replace it with real CFPB rows (task M1). The columns
  will not change, so you can build on it now. **Never draw conclusions from it.**
- All pipeline files (`historical_load.py`, `api_collector.py`, `spark_job.py`,
  `load_mongo.py`, `queries.py`) are placeholders.

---

## 2. What you own and what you don't

| You own (create/edit freely) | Malak owns (ask first) | Shared (change via PR, both review) |
|---|---|---|
| `database/` | `ingestion/` | `docker-compose.yml`, `Dockerfile`, `Makefile` |
| `analytics/` | `processing/` | `requirements-*.txt`, `config/` |
| `dashboard/` | | `tests/test_smoke.py`, `tests/conftest.py`, `tests/sample/` |
| `docs/questions.md`, `docs/metrics.md`, `docs/architecture.md`, root `README.md` | | `docs/data_dictionary.md` (it holds the contract, §4) |
| `docs/contribution_log_zahraa.md`, `docs/work_plan_zahraa.md` | `docs/contribution_log_malak.md`, `docs/work_plan_malak.md` | |
| your own test files: `tests/test_database_*.py`, `tests/test_dashboard_*.py` | `tests/test_ingestion_*.py`, `tests/test_processing_*.py` | |

You may **import** from Malak's code (e.g. `processing.schema.COLUMN_RENAMES`), but don't
edit it. If you need something from her side, open an issue titled `[request] ...`.

---

## 3. How we work on GitHub

1. **Never commit directly to `main`.** Always use a branch:
   `git switch main && git pull && git switch -c zahraa/<short-topic>` (e.g. `zahraa/mongo-indexes`).
2. Small commits with clear messages: `database: add indexes for state and sub_issue queries`.
   Prefix with the folder: `database:`, `dashboard:`, `analytics:`, `docs:`.
3. Before opening a pull request, run `make test`. All tests must pass.
4. Open a PR into `main` and ask Malak to review. Merge after her approval. Same rule the
   other way round: you review Malak's PRs.
5. Never commit `.env`, anything in `data/`, ZIP files, or CSVs other than `tests/sample/`.
   `.gitignore` blocks most of this, so don't force it with `git add -f`.
6. After each working session, add a line to `docs/contribution_log_zahraa.md`.
   The course grades individual contributions, so keep it honest and up to date.
7. **No new library, service or container without agreement.** If you need one (e.g.
   Plotly, JupyterLab), propose it in a PR that touches only `requirements-*.txt` /
   `docker-compose.yml`, pin the exact version, and say why.

---

## 4. The contract between our two halves (do not change alone)

This is what keeps our work compatible. Malak **produces** this data; you **consume** it.
Changes need a PR that updates `docs/data_dictionary.md` and is approved by both of us.

**4.1 Curated dataset (Malak → you)**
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
| `complaint_what_happened` | string | narrative; kept in curated, **not loaded into Mongo** (no NLP) |
| `_source` | string | `"historical"` or `"api"` |
| `_run_id`, `_ingested_at` | string, timestamp | lineage |

- Data quality output: `cfpb/quality/run_id=<id>.json`. Last successful run and
  high-water mark: `cfpb/state/`. You may *read* these to show data freshness and quality
  in the dashboard.

**4.2 Serving layer (you own it; Malak reads it only in the end-to-end test)**
- Database `cfpb`. Collections: `complaints` (`_id` = `complaint_id`),
  `agg_sub_issue_monthly`, `agg_state`, `agg_company_response`, `load_runs`.
- The dashboard reads only aggregate collections (fast), and `complaints` only for
  drill-downs.

**4.3 Shared Spark session**
- To read curated Parquet from MinIO, use `processing.spark_job.build_spark()` (Malak adds
  the MinIO/s3a settings in task M3). Don't write your own Spark/MinIO configuration.

---

## 5. Your tasks, in order

Each task lists the goal, the files, when it counts as done, and a prompt.
Tasks Z1–Z4 do **not** need anything from Malak: they work on the sample.

### Z0 · Get the stack running on your machine
- Accept the GitHub invite, clone, `cp config/.env.example .env`, edit the passwords,
  `make up`, `make test`, open <http://localhost:8501>.
- No `make` on Windows? See the README table "Without make".
- **Done when:** the dashboard shows 🟢 MongoDB connected and all smoke tests pass.

### Z1 · Freeze the analytical questions and metrics
- Files: `docs/questions.md`, `docs/metrics.md`.
- Why first: every query, chart and the report depend on these. Changing them late wastes work.
- **Done when:** each question has an ID (Q1…), exact metric definitions (numerator,
  denominator, filters, date range), and Malak has approved the PR.

> **Prompt (Z1):**
> *[paste the context block from §7]* Help me finalise `docs/questions.md` and
> `docs/metrics.md`. Our scope is CFPB Debt collection complaints, focused on
> (1) sub-issue breakdown, (2) state-level variation, (3) company response categories.
> For each question, give the exact metric: numerator, denominator, filters, handling of
> nulls and of "In progress" responses, and which columns from the contract in §4.1 it
> uses. Keep 6–8 questions answerable with these columns only — no NLP on narratives,
> no ML. Point out any question that the data cannot answer fairly (e.g. company
> "quality") and suggest a better wording.

### Z2 · MongoDB schema and indexes
- Files: `database/load_mongo.py` (`create_indexes`), a short "Serving layer" section in
  `docs/architecture.md`.
- Why: indexes must match the queries in Z1. A JSON-schema validator catches bad loads early.
- **Done when:** `create_indexes()` is idempotent (safe to run twice), each index is
  justified by a question ID, and an optional `$jsonSchema` validator is on `complaints`.

> **Prompt (Z2):**
> *[context block]* In `database/load_mongo.py`, implement `create_indexes(db)` for
> MongoDB 7 using pymongo 4.17. The `complaints` collection follows the contract below
> *[paste §4.1–4.2]*. The queries are *[paste your questions from Z1]*. Propose the
> smallest set of indexes (single and compound) that support these queries, and explain
> each index in a comment, citing the question ID. Also add an optional `$jsonSchema`
> validator for `complaints` (required: `_id`, `date_received`, `product`). Make
> everything idempotent. Use only `database/mongo_client.py` to connect.

### Z3 · Loader working on the sample
- Files: `database/load_mongo.py`, `tests/test_database_load.py`.
- Why: you can build and test the whole serving layer now, before the Spark job exists.
- Approach: read `tests/sample/sample.csv` with Spark using `processing.schema`
  (`RAW_SCHEMA`, `CSV_READ_OPTIONS`, `COLUMN_RENAMES`), convert it to the contract shape
  (`timely` → bool, `tags` → array, empty → null), then upsert with `_id = complaint_id`.
  Keep the "read source" step in one function, so later you only swap it to
  `read_curated()` (Parquet from MinIO) when Malak's M4 is merged.
- **Done when:** loading twice gives the same count (no duplicates), a record is written
  to `load_runs`, and tests use a separate database `cfpb_test` that they clean up.

> **Prompt (Z3):**
> *[context block]* Implement `database/load_mongo.py`. Step 1: a function
> `read_sample(spark)` that reads `tests/sample/sample.csv` using `RAW_SCHEMA`,
> `CSV_READ_OPTIONS` and `COLUMN_RENAMES` from `processing/schema.py` (import them, do
> not modify that file) and returns a DataFrame matching this contract: *[paste §4.1]*.
> Step 2: `load_complaints(db, df)` that upserts in batches of 1,000 using `ReplaceOne`
> with `upsert=True` and `_id = complaint_id`, excluding `complaint_what_happened`.
> Step 3: write a `load_runs` document (run id, start/end time, rows read, upserted,
> modified). Step 4: a `main()` with `--source sample|curated` (curated can raise
> NotImplementedError for now). Then write pytest tests in `tests/test_database_load.py`
> against a database named `cfpb_test` that prove the load is idempotent. Keep the code
> simple and commented. I need to explain it in a demo.

### Z4 · Aggregates and reusable queries
- Files: `database/load_mongo.py` (`build_aggregates`), `database/queries.py`,
  `tests/test_database_queries.py`.
- Why: the dashboard and the notebook must use the **same** numbers, so both call `queries.py`.
- **Done when:** one function per question ID returns a pandas DataFrame, aggregates are
  rebuilt after each load, and tests check totals (e.g. sum of state counts = total complaints).

> **Prompt (Z4):**
> *[context block]* Implement `database/queries.py` with one function per question
> *[paste Z1 list]*, each using a MongoDB aggregation pipeline (pymongo 4.17) and
> returning a pandas DataFrame with clear column names. Also implement
> `build_aggregates(db)` in `database/load_mongo.py` that rebuilds
> `agg_sub_issue_monthly`, `agg_state`, `agg_company_response` with `$merge` or
> `$out`. Add pytest tests that load the sample into `cfpb_test` and check consistency,
> e.g. the sum over states equals the total count. Explain each pipeline stage in a comment.

### Z5 · Analysis notebook
- Files: `analytics/analysis.ipynb` (+ a PR proposing JupyterLab, see §3 rule 7).
- Why: this is where the report's findings come from. It must call `database/queries.py`,
  not copy queries into cells.
- **Done when:** each section answers its question with one chart and a short written
  interpretation that includes the limitations. It runs top-to-bottom without errors.
- Note: final numbers must come from **real** data (after M1/M4), not the synthetic sample.

> **Prompt (Z5):**
> *[context block]* I'm filling `analytics/analysis.ipynb`, which already has section
> headings. For each section, write cells that call functions in `database/queries.py`
> (do not write new Mongo queries in the notebook), make one clear chart with
> matplotlib (pandas plotting is fine), and leave a markdown cell for my interpretation
> with the denominator and date range stated. Remind me where the "published complaints
> only; counts do not measure company quality" caveat must appear.

### Z6 · Dashboard
- Files: `dashboard/app.py` (split into `dashboard/views/*.py` if it grows).
- Why: this is the main demo deliverable.
- Must keep: the MongoDB status check, the friendly "database down" message, and the
  limitations note on every view.
- **Done when:** there are 3 views (sub-issues, states, company responses), filters for
  date range / state / sub-product, data-freshness information (last load time from
  `load_runs`), and charts that read only the `agg_*` collections via `queries.py`.

> **Prompt (Z6):**
> *[context block]* Extend `dashboard/app.py` (Streamlit 1.66). Keep the existing
> MongoDB status check, the friendly error when MongoDB is down, and the limitations
> warning. Add three views: sub-issue breakdown, state variation, company response
> categories. Use sidebar filters (date range, state, sub-product) and get the data only
> through `database/queries.py`. Cache query results with `st.cache_data(ttl=300)`.
> Show "data last loaded at …" from the `load_runs` collection. Use built-in Streamlit
> charts, or tell me first if another library is really needed.

### Z7 · Documentation and delivery
- Files: `README.md`, `docs/architecture.md`, `docs/data_dictionary.md` (with Malak),
  a demo script `docs/demo_script.md`, report sections.
- **Done when:** someone new can clone, run and understand the project from the README
  alone, and the demo script runs in under 10 minutes.

> **Prompt (Z7):**
> *[context block]* Review `README.md` and the `docs/` files as a newcomer would. List
> anything that's missing, out of date or inconsistent with the code (commands, ports,
> collection names, column names). Then draft `docs/demo_script.md`: a 10-minute demo
> covering architecture, a pipeline run, data quality/quarantine, MongoDB, and the
> dashboard, saying which of us presents each part.

---

## 6. Things you can add (in scope; agree in an issue first)

- **Per-capita view:** a state population reference file (e.g. US Census 2020
  apportionment counts) stored as `database/reference/state_population.json` (JSON,
  because `*.csv` is git-ignored), used for "complaints per 100k residents".
- **Data-quality panel** in the dashboard, reading Malak's `cfpb/quality/` reports
  (rows quarantined by reason, duplicates removed).
- **Query performance evidence:** `explain()` before/after indexes for 2–3 queries.
  Good material for the report.
- **CSV download button** for each dashboard table.

**Out of scope (don't build):** streaming, machine learning, NLP or sentiment on
narratives, new databases, cloud deployment, changing the CSV/curated column names.

---

## 7. Context block: paste this at the start of every AI-assistant session

```text
Project: "Public Banking Complaints Data Platform", university course Big Data
Frameworks (020IABDM2), Option 4: CFPB Consumer Complaint Database, Product = "Debt collection".
Analytical focus: sub-issue breakdown, state variation, company response categories.
Architecture: Python collector -> MinIO (bucket "cfpb": raw/ curated/ quarantine/ quality/ state/)
-> PySpark 3.5.9 local mode (curated layer + quality) -> MongoDB 7.0 (serving) -> Streamlit 1.66.
Everything runs in Docker Compose. Python 3.11. Package versions are pinned in requirements-*.txt.
Scope: batch + scheduled incremental ingestion only. NO streaming, NO machine learning, NO NLP.
Conventions: settings come from environment variables (.env, see config/.env.example);
connect to MongoDB only via database/mongo_client.py and to MinIO via ingestion/common/minio_client.py;
column names come from processing/schema.py (COLUMN_RENAMES).
I am Zahraa. I own database/, analytics/, dashboard/. Only change files in my folders.
Do not add new libraries, services or containers without asking me first, and explain why.
Keep the code simple, commented and testable with pytest. I must be able to explain it in a demo.
```

---

## 8. Hand-offs with Malak

| What | From → To | Needed for |
|---|---|---|
| Real sample replaces synthetic sample (M1) | Malak → you | Realistic testing; same columns |
| `build_spark()` with MinIO access (M3) | Malak → you | Z3 switch from sample to curated |
| Curated Parquet following §4.1 (M4) | Malak → you | Real loads, real analysis (Z5) |
| Quality reports in `cfpb/quality/` (M4) | Malak → you | Optional data-quality panel |
| Final question list (Z1) | you → Malak | She checks the columns you need are kept and clean |
| Mongo loader + aggregates (Z3/Z4) | you → Malak | End-to-end run (M8) |

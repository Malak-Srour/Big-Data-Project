# Brief coverage: what the course brief required, what we did differently, what we added

<!-- Generated from dashboard/brief_coverage.json by `python -m dashboard.brief_coverage`. Edit the JSON, not this file. -->

Checked against the code, the tests and the real data on 2026-12-03. The same table is shown in the dashboard on the page **Project scope** (`dashboard/pages/6_Project_scope.py`).

Status words:

- **Done**: Done as the brief asks.
- **Done differently**: Done, but not exactly as the brief asks (the note says how and why).
- **Not done**: Not done.
- **Document still to write**: A document the brief asks for that is not written yet.
- **Extra**: Not asked by the brief: work the team added.

## Summary

| Group | Done | Done differently | Not done | Document still to write | Extra | Rows |
|---|---|---|---|---|---|---|
| Required by the brief | 101 | 18 | 1 | 2 | – | 122 |
| Optional in the brief, done | 1 | – | – | – | – | 1 |
| Extra work by the team (not asked by the brief) | – | – | – | – | 32 | 32 |

Of the 122 required rows, 101 are done as asked, 18 are done differently, 1 is not done and 2 are documents still to write.

## What is done differently or not done (read this first)

- The official CFPB API answers HTTP 403 to our automated client, so the API collector is built and tested only against a fake server. Real updates come from the official daily bulk file.
- The technical report (4,000-5,000 words) and the two individual reflections are not written yet.
- There is no freshness threshold and no test for one: freshness is shown as dates (newest complaint, last load, aggregates built), not as one ingestion-lag number.
- Path names differ from the brief's example: `raw/historical/` instead of `raw/cfpb/full_load/`, `page_N.json` instead of `response_N.json`, no `domain=` level, and the quality report is `quality/run_id=<id>.json`.
- The extracted CSV is stored gzip-compressed (`complaints.csv.gz`, 373 MB instead of 5.9 GB); gunzip gives the exact file.
- Only the monthly cube is built by Spark; the per-question dashboard collections are built by MongoDB aggregation pipelines.
- Quality rules are partly simpler than the brief: category changes are handled by one rule (the analysis starts in May 2017), unexpected `timely` values become empty, and there is one 5 % quarantine limit instead of a threshold per field.
- Some tests are manual or run in a special way: dashboard tests use a hand-installed pytest (the image rebuild failed on a slow network); the 400 px check and query latency are measured by hand.
- Other differences: the sample curated output is made on demand (not committed), a two-person team covers the five roles, and the demonstration is planned for 10 minutes instead of 15.

Every row with one of these statuses:

| Brief section | Requirement | Status | How and why |
|---|---|---|---|
| 5 Architecture | Layer 1 Collection: Python collector, historical download and scheduled incremental collection | **Done differently** | Both collectors are written. The official API answers HTTP 403 to automated clients from our network, so the API collector is tested only with a fake server; the real daily updates come from the official daily bulk file (same CFPB data). |
| 8.1 Historical collection | Store an extracted copy in the same dated path | **Done differently** | The extracted CSV is stored gzip-compressed: the plain file is 5.9 GB and the laptop disk is small. Unzipped it is the exact extracted file; its SHA-256 is in the manifest. Only the newest snapshot (2026-11-28) has it; the older kept snapshot (2026-11-22) was stored before this feature. |
| 8.2 Incremental collection | Use the official API with a defined time window | **Done differently** | Written and tested with a fake server, but the real API refuses our client with HTTP 403 (we do not disguise the client). Real incremental updates come from the official daily bulk file (HEAD/conditional GET, then the scheduler). |
| 8.3 Raw naming | Full load path like `raw/cfpb/full_load/ingest_date=YYYY-MM-DD/complaints.csv.zip` | **Done differently** | The bucket is called `cfpb` (so `cfpb/` comes before `raw/`), and the folder is `historical`, not `full_load`. Same information, different order; the brief calls its structure "one acceptable structure". |
| 8.3 Raw naming | API path like `raw/cfpb/api/ingest_date=.../run_id=.../response_<page>.json` | **Done differently** | Files are named `page_<number>.json` instead of `response_<page>.json`. |
| 8.3 Raw naming | Curated path like `curated/complaints/domain=<group-domain>/year=YYYY/month=MM/` | **Done differently** | No `domain=` level: the project holds one domain only (Debt collection). Spark writes the month without a leading zero (`month=1`). |
| 8.3 Raw naming | Quality report path like `quality/run_id=<value>/quality_report.json` | **Done differently** | One JSON file per run instead of a folder with `quality_report.json`; also copied to MongoDB `quality_reports`. |
| 8.4 Spark processing | Dashboard-ready aggregates | **Done differently** | One aggregate (the monthly cube, 206,708 rows) is built by Spark. The per-question collections are built by MongoDB aggregation pipelines from the loaded data, so the notebook and dashboard use the same query functions. |
| 8.5 Data quality | Validity: `timely` within expected values | **Done differently** | Any other value becomes null and shows in the null rate of `timely`; it is not quarantined or listed apart. |
| 8.5 Data quality | Consistency: product/issue/sub-issue combinations reviewed for historical changes | **Done differently** | We found that the CFPB changed the debt collection issue and sub-issue list on 24 April 2017, so every analysis starts in May 2017 (rule R2). There is no automatic check of each issue/sub-issue pair; older categories stay in the data (they appear in the Explorer if the date range starts before 2017-05). |
| 8.5 Data quality | Timeliness: latest source date and ingestion lag; freshness metric | **Done differently** | Every page shows the newest complaint date, the MongoDB load time and the aggregate build time. The ingestion lag is not computed as one number and there is no freshness threshold that fails a run. |
| 8.5 Data quality | Acceptance thresholds defined before looking at the results | **Done differently** | One gate threshold (at most 5 % quarantined) plus the cube reconciliation, both set before the first real run. There are no separate thresholds per field (for example for null rates). |
| 11 Deliverables | Technical report (4,000-5,000 words) | **Document still to write** | Not written yet. The material is ready in `docs/` and the notebook. |
| 11 Deliverables | Data artefacts: sample curated output | **Done differently** | Created on demand from the 5,000-row sample; not committed because `data/` and `*.parquet` are git-ignored. The curated columns are listed in docs/data_dictionary.md. |
| 11 Deliverables | Demonstration (15 min + 5) with one controlled rerun | **Done differently** | Prepared, not given yet: demo script, slides and a spoken script. The talk is planned for 10 minutes, shorter than the 15 + 5 minutes in the brief. The controlled rerun is `make pipeline`: the file is unchanged, so the heavy steps are skipped. |
| 11 Deliverables | Individual reflection (500-750 words each) | **Document still to write** | Not written yet; the contribution logs are task tables, not reflections. |
| 11 Deliverables | Team roles covered | **Done differently** | A two-person team covers all five roles: one person acquisition + data engineering, the other database + analytics + visualisation; integration, testing and the demo are shared. |
| 14 Testing | Quality test: freshness threshold | **Not done** | There is no freshness threshold in the code, so there is no test for it. |
| 14 Testing | Database test: representative query latency | **Done differently** | Latency is measured and written down (explain, with and without index), not checked by an automated test. |
| 14 Testing | Dashboard tests run inside the dashboard image | **Done differently** | The rebuild of the dashboard image failed on the slow network, so pytest was installed by hand in the running container. The next successful `docker compose build dashboard` includes it. |
| 14 Testing | Dashboard test: mobile-width check | **Done differently** | Manual check: every page captured at 400 px and 1440 px with headless Edge and looked at; not an automated test. |

## Required by the brief

| Brief section | What the brief asks | Where it is in the project | Status | Note |
|---|---|---|---|---|
| 5 Architecture | Layer 1 Collection: Python collector, historical download and scheduled incremental collection | `ingestion/historical_load.py`, `ingestion/api_collector.py`, `ingestion/scheduler.py` (service `scheduler`, daily 02:00 UTC) | **Done differently** | Both collectors are written. The official API answers HTTP 403 to automated clients from our network, so the API collector is tested only with a fake server; the real daily updates come from the official daily bulk file (same CFPB data). |
| 5 Architecture | Layer 2 Raw storage in MinIO | bucket `cfpb`, prefixes `raw/historical/`, `raw/api/` | **Done** | Source files stored unchanged, with SHA-256. |
| 5 Architecture | Layer 3 Processing with Apache Spark | `processing/spark_job.py`, `processing/transform.py`, `processing/quality.py` | **Done** | PySpark 3.5 in local mode in the `pipeline` container. |
| 5 Architecture | Layer 4 Serving in MongoDB | `database/load_mongo.py`, collection `complaints`, `agg_*` collections | **Done** | – |
| 5 Architecture | Layer 5 Analysis: reproducible notebook or script with saved outputs | `analytics/analysis.ipynb` (committed with outputs; `make notebook`) | **Done** | – |
| 5 Architecture | Layer 6 Visualisation in Streamlit | `dashboard/app.py`, `dashboard/pages/` | **Done** | – |
| 5 Architecture | Layer 7 Operations: Docker Compose and GitHub | `docker-compose.yml`, `Makefile`, `README.md`, git history | **Done** | – |
| 5 Architecture | Historical and incremental paths converge on the same curated schema | `transform.from_raw_csv` and `transform.from_api_pages` -> `CURATED_SCHEMA` (`processing/schema.py`) | **Done** | Tested with the sample and fake API pages (`test_from_api_pages_types_and_lineage`). Real curated data comes only from the bulk file (API blocked). |
| 5 Architecture | The dashboard never reads the raw layer | `dashboard/common.py::load` reads only MongoDB (`agg_*`, `load_runs`, `quality_reports`, `raw_manifest`) | **Done** | `raw_manifest` holds only file metadata (name, size, SHA-256, counts), no records. |
| 5 Architecture | Batch, not streaming | `ingestion/scheduler.py` (one run per day) | **Done** | – |
| 5.2 Run log | Run id and start/end timestamps | `ingestion/common/state.py::RunLog` -> MinIO `state/run_logs/<step>/<run_id>.json` | **Done** | Also `duration_s` and `status`; a failed run is logged with the error. |
| 5.2 Run log | Source URL/endpoint and non-secret request parameters | run log `endpoint`, `request_params` (API); `source`, `request` (bulk file) | **Done** | – |
| 5.2 Run log | Requested date window and pagination state | run log `requested_window`, `pagination` (`api_collector.collect`) | **Done** | The bulk file has no window or pages; its log says so (`REQUEST_NOTES`). |
| 5.2 Run log | HTTP status, retry count and final outcome | run log `http` (`requests`, `retries`, `last_status`, `status_counts`), `result`, `status` | **Done** | Example: the real API run of 2026-12-03 logged `403`, result `blocked`. |
| 5.2 Run log | Raw file name or object path | run log `prefix`, `page_objects` (API); `object`, `csv_gz_object`, `manifest_object` (bulk file) | **Done** | – |
| 5.2 Run log | Record count and, where feasible, file checksum | run log `records`, per-page `sha256`; `sha256`, `csv_sha256` for the bulk file | **Done** | – |
| 5.2 Run log | High-water mark for the next run | run log `high_water_mark_for_next_run` (`state.note_high_water_mark`); `state/high_water_mark.json` | **Done** | – |
| 8.1 Historical collection | Scripted, reproducible download of the full CSV ZIP | `ingestion/historical_load.py` (`make snapshot`, `make ingest`) | **Done** | Conditional GET, resume with HTTP Range, bounded retries. |
| 8.1 Historical collection | Never edit the source file | ZIP uploaded byte for byte; SHA-256 in object metadata and manifest | **Done** | – |
| 8.1 Historical collection | Store the original archive in a dated raw path | `raw/historical/ingest_date=YYYY-MM-DD/complaints.csv.zip` | **Done** | – |
| 8.1 Historical collection | Store an extracted copy in the same dated path | `raw/historical/ingest_date=YYYY-MM-DD/complaints.csv.gz` | **Done differently** | The extracted CSV is stored gzip-compressed: the plain file is 5.9 GB and the laptop disk is small. Unzipped it is the exact extracted file; its SHA-256 is in the manifest. Only the newest snapshot (2026-11-28) has it; the older kept snapshot (2026-11-22) was stored before this feature. |
| 8.1 Historical collection | Manifest with source, download time, size, checksum and record count | `raw/historical/ingest_date=.../manifest.json`; MongoDB `raw_manifest`; Data quality page | **Done** | Real manifest: 19,514,116 rows, 1,248,220 Debt collection rows, ZIP 373,082,280 bytes, SHA-256 of ZIP and CSV. |
| 8.1 Historical collection | Another team member can repeat the load from an empty environment | `README.md` Quick start (fresh clone); local inbox `data/complaints.csv.zip` when the URL is blocked | **Done** | – |
| 8.2 Incremental collection | Use the official API with a defined time window | `ingestion/api_collector.py` (`--since`/`--until`, high-water mark) | **Done differently** | Written and tested with a fake server, but the real API refuses our client with HTTP 403 (we do not disguise the client). Real incremental updates come from the official daily bulk file (HEAD/conditional GET, then the scheduler). |
| 8.2 Incremental collection | Persist raw API results before transformation | `raw/api/ingest_date=.../run_id=.../page_NNNNN.json`, stored unchanged | **Done** | No real API pages exist in MinIO (API blocked); tested with `FakeMinio`. |
| 8.2 Incremental collection | Handle pagination | `api_collector.collect` (`frm` offset, 100 per page, one day at a time) | **Done** | Test `test_paginates_and_stores_pages_unchanged`. |
| 8.2 Incremental collection | Handle timeouts, rate errors (429) and temporary failures (5xx, network) | `api_collector.fetch_page` (60 s timeout, `RETRY_STATUSES`, `Retry-After`) | **Done** | Test `test_retries_then_succeeds` (503, connection error, 429). A timeout takes the same path as a network error. |
| 8.2 Incremental collection | Bounded retries with logging | `fetch_page` (max attempts, exponential backoff), run log `http.retries` | **Done** | – |
| 8.2 Incremental collection | High-water mark | `state/high_water_mark.json`; moves forward only after a fully successful run | **Done** | Tests `test_advances_high_water_mark_on_success`, `test_high_water_mark_never_moves_backwards`. |
| 8.2 Incremental collection | Small overlap between windows | `OVERLAP_DAYS` = 3 (`CFPB_API_OVERLAP_DAYS`) | **Done** | Test `test_uses_high_water_mark_minus_overlap`. |
| 8.2 Incremental collection | Duplicates removed by Complaint ID | `transform.deduplicate` | **Done** | – |
| 8.2 Incremental collection | Re-running the same window creates no duplicate curated records | full recompute in `spark_job` + dedupe; upsert by `_id` in `load_mongo` | **Done** | Tests `test_minio_pipeline` (second run, same curated count), `test_load_is_idempotent`. |
| 8.3 Raw naming | Paths separate source type and ingestion date | `raw/historical/ingest_date=YYYY-MM-DD/`, `raw/api/ingest_date=YYYY-MM-DD/run_id=<id>/` | **Done** | – |
| 8.3 Raw naming | Full load path like `raw/cfpb/full_load/ingest_date=YYYY-MM-DD/complaints.csv.zip` | bucket `cfpb`, `raw/historical/ingest_date=YYYY-MM-DD/complaints.csv.zip` | **Done differently** | The bucket is called `cfpb` (so `cfpb/` comes before `raw/`), and the folder is `historical`, not `full_load`. Same information, different order; the brief calls its structure "one acceptable structure". |
| 8.3 Raw naming | API path like `raw/cfpb/api/ingest_date=.../run_id=.../response_<page>.json` | `raw/api/ingest_date=.../run_id=.../page_00001.json` | **Done differently** | Files are named `page_<number>.json` instead of `response_<page>.json`. |
| 8.3 Raw naming | Curated path like `curated/complaints/domain=<group-domain>/year=YYYY/month=MM/` | `curated/complaints/year=YYYY/month=M/` | **Done differently** | No `domain=` level: the project holds one domain only (Debt collection). Spark writes the month without a leading zero (`month=1`). |
| 8.3 Raw naming | Quality report path like `quality/run_id=<value>/quality_report.json` | `quality/run_id=<value>.json` | **Done differently** | One JSON file per run instead of a folder with `quality_report.json`; also copied to MongoDB `quality_reports`. |
| 8.4 Spark processing | Explicit schema or controlled inference, plus validation | `processing/schema.py` (`RAW_SCHEMA`, `CURATED_SCHEMA`, header check `enforceSchema=false`) | **Done** | – |
| 8.4 Spark processing | Standardised column names and trimmed strings | `transform.from_raw_csv` (snake_case), `transform.standardize` (trim, empty -> null) | **Done** | Test `test_standardize_cleans_values`. |
| 8.4 Spark processing | Date parsing with invalid-date detection | typed CSV read with corrupt-record column; `from_api_pages` flags unparseable dates; reason `malformed_row` | **Done** | Test `test_validate_rules` (malformed row). Real run: 0 malformed rows. |
| 8.4 Spark processing | Normalise yes/no and missing categorical values | `transform.standardize` (`timely` -> boolean, empty strings -> null, `tags` -> array) | **Done** | – |
| 8.4 Spark processing | Filter to the group's product domain | `transform.filter_product` (product = "Debt collection") | **Done** | Test `test_filter_product_keeps_only_debt_collection`. |
| 8.4 Spark processing | Deduplicate by Complaint ID with a documented tie-breaking rule | `transform.deduplicate`; rule in `processing/README.md` | **Done** | Newest `_ingested_at` wins; on a tie the API row wins over the bulk file. Tests `test_deduplicate_*`. |
| 8.4 Spark processing | Derived year, month and year-month | `transform.to_curated` (`year`, `month`, `year_month`) | **Done** | Test `test_to_curated_derives_year_month_and_lag`. |
| 8.4 Spark processing | Derived processing lag (received -> sent to company), kept apart from resolution time | `processing_lag_days` (`transform.derived_columns`); docs/metrics.md M14 | **Done** | Named and documented as the CFPB routing lag, not company resolution time. |
| 8.4 Spark processing | Quarantine or report rejected and suspicious records | `transform.validate` -> `quarantine/run_id=<id>/` with `reason` | **Done** | Real run 2026-12-03: 1,908 quarantined (1,754 sent before received, 154 unknown state). |
| 8.4 Spark processing | Curated record-level data | `curated/complaints/` Parquet, partitioned by year/month | **Done** | 1,246,312 rows on 2026-12-03. |
| 8.4 Spark processing | Dashboard-ready aggregates | Spark: `aggregates/monthly_cube/` -> `agg_cube_monthly`; MongoDB: the other `agg_*` collections (`database/aggregates.py`) | **Done differently** | One aggregate (the monthly cube, 206,708 rows) is built by Spark. The per-question collections are built by MongoDB aggregation pipelines from the loaded data, so the notebook and dashboard use the same query functions. |
| 8.5 Data quality | Uniqueness: Complaint ID not null and unique; duplicate count before/after | rule `missing_complaint_id`; report `duplicates_removed`; MongoDB `_id` = complaint_id | **Done** | – |
| 8.5 Data quality | Completeness: missingness per field | report `null_rate` (every curated column); Data quality page; notebook section 6 | **Done** | – |
| 8.5 Data quality | Validity: dates parse | rules `malformed_row`, `missing_date_received`, `sent_before_received` | **Done** | – |
| 8.5 Data quality | Validity: `timely` within expected values | `standardize`: Yes/No -> true/false | **Done differently** | Any other value becomes null and shows in the null rate of `timely`; it is not quarantined or listed apart. |
| 8.5 Data quality | Validity: state codes follow an approved reference | `VALID_STATE_CODES` (`processing/schema.py`), rule `unknown_state` | **Done** | 154 rows quarantined in the last run. |
| 8.5 Data quality | Consistency: product/issue/sub-issue combinations reviewed for historical changes | docs/metrics.md R2, docs/questions.md | **Done differently** | We found that the CFPB changed the debt collection issue and sub-issue list on 24 April 2017, so every analysis starts in May 2017 (rule R2). There is no automatic check of each issue/sub-issue pair; older categories stay in the data (they appear in the Explorer if the date range starts before 2017-05). |
| 8.5 Data quality | Timeliness: latest source date and ingestion lag; freshness metric | report `date_received_max`; manifest `max_date_received`; `last_updated()` caption on every page | **Done differently** | Every page shows the newest complaint date, the MongoDB load time and the aggregate build time. The ingestion lag is not computed as one number and there is no freshness threshold that fails a run. |
| 8.5 Data quality | Integrity: record counts reconcile across raw, curated and loaded layers | Data quality page "Rows through the layers"; `load_runs`; cube check `cube_reconciled` | **Done** | 2026-12-03: 1,248,220 raw Debt collection rows - 1,908 quarantined = 1,246,312 curated = 1,246,312 in MongoDB = cube sum. |
| 8.5 Data quality | Acceptance thresholds defined before looking at the results | `DEFAULT_MAX_QUARANTINE_SHARE = 0.05` (`processing/quality.py`), cube reconciliation; work plan | **Done differently** | One gate threshold (at most 5 % quarantined) plus the cube reconciliation, both set before the first real run. There are no separate thresholds per field (for example for null rates). |
| 8.6 MongoDB | A curated complaint collection | `complaints` (1,246,312 documents) | **Done** | – |
| 8.6 MongoDB | At least one aggregate collection designed for the dashboard | `agg_*` (17 collections incl. `agg_cube_monthly`) | **Done** | – |
| 8.6 MongoDB | Complaint ID as stable identifier with uniqueness | `_id` = complaint_id (unique by MongoDB) | **Done** | – |
| 8.6 MongoDB | Indexes for the dashboard's actual filters | `COMPLAINT_INDEXES` in `database/load_mongo.py` (date, state+date, issue+sub-issue+date, sub-product+date, response+date, company); `year_month` index on `agg_cube_monthly` | **Done** | – |
| 8.6 MongoDB | Document whether dates are native date types and why | docs/data_dictionary.md, docs/architecture.md | **Done** | Stored as native BSON dates (midnight UTC), because MongoDB has no plain date type and range filters need real dates. |
| 8.6 MongoDB | At least five meaningful aggregation queries | `database/queries.py` (Q1-Q8, CM1-CM3: 17 query functions that run MongoDB aggregations) | **Done** | – |
| 8.6 MongoDB | Measured query execution before and after indexing | docs/performance.md "Index evidence"; `database/index_evidence.py` | **Done** | Method: the same query with the planner's index and forced to a collection scan (`hint($natural)`), with `explain`. Indexes are not dropped. |
| 8.6 MongoDB | Bulk loading or upsert so repeated runs are safe | `load_mongo` (`bulk_write` of `ReplaceOne(upsert=True)`) | **Done** | Test `test_load_is_idempotent`. |
| 8.7 Reproducibility | Docker Compose | `docker-compose.yml` (project `cfpb-platform`: minio, mongodb, pipeline, scheduler, dashboard) | **Done** | – |
| 8.7 Reproducibility | Secrets and environment values outside source code | `.env` (git-ignored), read by Compose | **Done** | – |
| 8.7 Reproducibility | Example environment file with placeholders | `config/.env.example` | **Done** | – |
| 8.7 Reproducibility | Pinned dependency versions | `requirements-*.txt` (all `==`), image tags (`mongo:7.0.45`, MinIO release tags, `python:3.11.18`) | **Done** | – |
| 8.7 Reproducibility | Start, stop, reset and test instructions | `README.md` (Make commands, Quick start, Troubleshooting); `Makefile` | **Done** | – |
| 8.7 Reproducibility | A small development sample or sampling script | `tests/sample/sample.csv` (5,000 rows), `ingestion/make_sample.py`, `ingestion/make_synthetic_sample.py` | **Done** | – |
| 8.7 Reproducibility | The full dataset is not committed | `.gitignore` (`data/`, `*.zip`, `*.csv` except the sample, `*.parquet`) | **Done** | – |
| 9.1 Common measures | Total complaints in the domain and period | `queries.overview` -> `agg_overview`; Home page; notebook section 1 | **Done** | – |
| 9.1 Common measures | Complaints by month and year with month-on-month / year-on-year change | `monthly_volume`, `yearly_volume` -> `agg_monthly`, `agg_yearly`; page Volume, channel, lag; notebook section 5 (CM1) | **Done** | – |
| 9.1 Common measures | Complaints by issue and sub-issue | `top_sub_issues` (Q1); Sub-issues page | **Done** | – |
| 9.1 Common measures | Complaints by state | `complaints_by_state` (Q4, counts and per 100,000); States page | **Done** | – |
| 9.1 Common measures | Complaints by submission channel | `complaints_by_channel`, `channel_trend` (CM2); page Volume, channel, lag; Explorer filter | **Done** | – |
| 9.1 Common measures | Company response category distribution | `response_categories` (Q6); Responses page | **Done** | – |
| 9.1 Common measures | Percentage timely | `timely_rate` (Q7); Responses page; Explorer tile | **Done** | – |
| 9.1 Common measures | Processing lag from receipt to sending to the company | `processing_lag`, `processing_lag_trend` (CM3); page Volume, channel, lag | **Done** | – |
| 9.1 Common measures | Data completeness and freshness measures | Data quality page (null rates, rows through layers); `last_updated()` caption | **Done** | Freshness is shown as dates (newest complaint, last load); see 8.5 timeliness. |
| 9.1 Common measures | At least one domain-specific comparison | Q3 issue mix by type of debt; Q8 relief rate by issue | **Done** | – |
| 9 Analytical questions | At least five analytical questions | docs/questions.md Q1-Q8 (+ CM1-CM3) | **Done** | Eight questions. |
| 9 Analytical questions | Group 4 focus: sub-issue composition, regional variation, company response categories | Q1-Q3 sub-issues, Q4-Q5 states, Q6-Q8 responses | **Done** | – |
| 9 Analytical questions | Cautions with every result (incomplete months, lag is not resolution time, channel is not preference) | docs/metrics.md R6 and M11-M15 cautions; notes on pages and in the notebook | **Done** | – |
| 10 Dashboard | Overview page: data, update time, scope | `dashboard/app.py` (Home): headline tiles, scope, `last_updated()` | **Done** | – |
| 10 Dashboard | Filters: date range and at least three categorical dimensions | `dashboard/pages/0_Explorer.py`: month from/to + state, issue, type of debt, submission channel | **Done** | Reads `agg_cube_monthly`; logic in `dashboard/explorer_logic.py`. |
| 10 Dashboard | Headline measures with precise definitions | tiles with `help` text (Home, Explorer, Volume page); docs/metrics.md | **Done** | – |
| 10 Dashboard | A time-series view | Explorer, Volume page (monthly), Sub-issues (Q2), Responses (timely per month) | **Done** | – |
| 10 Dashboard | An issue/product composition view | Sub-issues page (Q1, Q3), Explorer | **Done** | – |
| 10 Dashboard | A geographic or organisational comparison | States page (per 100,000 residents, issue mix vs national) | **Done** | – |
| 10 Dashboard | A response view | Responses page (Q6-Q8), Explorer | **Done** | – |
| 10 Dashboard | Clear titles, labels, units, legends, accessible colours | `dashboard/common.py` (fixed palette, wrapped labels, legends) | **Done** | Diverging charts use blue/red, not red/green. No formal contrast test was run. |
| 10 Dashboard | A visible data-quality or freshness indicator | `last_updated()` caption on every page; Data quality page | **Done** | – |
| 10 Dashboard | A limitations section | `LIMITATIONS_NOTE` on every chart section; limitations on Home and Explorer | **Done** | – |
| 10 Dashboard | Graceful handling of empty filters, missing values and database unavailability | `common.load` (friendly stop), `explorer_logic`, "Not recorded" group | **Done** | Tested in `tests/test_dashboard_pages.py` and `tests/test_dashboard_logic.py`. |
| 10 Dashboard | No display of raw records | pages read only aggregates and run metadata | **Done** | – |
| 11 Deliverables | Repository | git repository (feature branches merged into `main`) | **Done** | – |
| 11 Deliverables | README and runbook | `README.md`, folder READMEs | **Done** | – |
| 11 Deliverables | Technical report (4,000-5,000 words) | - | **Document still to write** | Not written yet. The material is ready in `docs/` and the notebook. |
| 11 Deliverables | Data artefacts: schema and data dictionary | `processing/schema.py`, `docs/data_dictionary.md` | **Done** | – |
| 11 Deliverables | Data artefacts: manifests | `manifest.json` in MinIO; MongoDB `raw_manifest`; Data quality page | **Done** | – |
| 11 Deliverables | Data artefacts: quality reports | MinIO `quality/`, MongoDB `quality_reports` | **Done** | – |
| 11 Deliverables | Data artefacts: sample curated output | `make process-sample` -> `data/local_run/` (not committed) | **Done differently** | Created on demand from the 5,000-row sample; not committed because `data/` and `*.parquet` are git-ignored. The curated columns are listed in docs/data_dictionary.md. |
| 11 Deliverables | Data artefacts: query examples | `database/queries.py`; README "Where each question is answered"; docs/performance.md | **Done** | – |
| 11 Deliverables | Dashboard with at least four analytical views | 7 pages: Explorer, Sub-issues, States, Responses, Data quality, Volume/channel/lag, Project scope | **Done** | – |
| 11 Deliverables | Demonstration (15 min + 5) with one controlled rerun | `docs/demo_script.md`, `docs/demo.html`, `docs/presentation_script.docx` | **Done differently** | Prepared, not given yet: demo script, slides and a spoken script. The talk is planned for 10 minutes, shorter than the 15 + 5 minutes in the brief. The controlled rerun is `make pipeline`: the file is unchanged, so the heavy steps are skipped. |
| 11 Deliverables | Individual contribution log | `docs/contribution_log_*.md` | **Done** | A table of tasks per person. |
| 11 Deliverables | Individual reflection (500-750 words each) | - | **Document still to write** | Not written yet; the contribution logs are task tables, not reflections. |
| 11 Deliverables | Team roles covered | `README.md` "Team roles" | **Done differently** | A two-person team covers all five roles: one person acquisition + data engineering, the other database + analytics + visualisation; integration, testing and the demo are shared. |
| 14 Testing | Collector tests: known date window, pagination, HTTP failure, timeout, empty response, repeated request | `tests/test_ingestion_api.py`, `tests/test_ingestion_historical.py` | **Done** | Retries (503, connection error, 429), 403, empty day, overlap, idempotent rerun. Timeout is covered by the same code path as a network error; no test raises `requests.Timeout` itself. |
| 14 Testing | Transformation tests: date parsing, null handling, column normalisation, domain filter, duplicate IDs | `tests/test_processing_transform.py` | **Done** | – |
| 14 Testing | Quality tests: required fields, allowed values, uniqueness, count reconciliation | `tests/test_processing_transform.py` (validate rules, quality report, cube reconciliation), `tests/test_end_to_end.py` | **Done** | – |
| 14 Testing | Quality test: freshness threshold | - | **Not done** | There is no freshness threshold in the code, so there is no test for it. |
| 14 Testing | Database tests: upsert safety, unique identifier, aggregate correctness | `tests/test_database_load.py`, `tests/test_database_indexes.py`, `tests/test_database_*.py` | **Done** | Uniqueness is shown by loading twice with the same count; no test inserts a duplicate `_id` on purpose. |
| 14 Testing | Database test: representative query latency | docs/performance.md, `database/index_evidence.py` | **Done differently** | Latency is measured and written down (explain, with and without index), not checked by an automated test. |
| 14 Testing | Dashboard tests: empty selection, invalid date range, missing category, database unavailable | `tests/test_dashboard_logic.py`, `tests/test_dashboard_pages.py` (Streamlit AppTest) | **Done** | 51 tests in the dashboard container. |
| 14 Testing | Dashboard tests run inside the dashboard image | `requirements-dashboard.txt` (pytest), `docker-compose.yml` (mounts `./tests`), `make test-dashboard` | **Done differently** | The rebuild of the dashboard image failed on the slow network, so pytest was installed by hand in the running container. The next successful `docker compose build dashboard` includes it. |
| 14 Testing | Dashboard test: mobile-width check | docs/test_evidence.md section 4 | **Done differently** | Manual check: every page captured at 400 px and 1440 px with headless Edge and looked at; not an automated test. |
| 14 Testing | End-to-end test on a small sample with reconciled counts | `tests/test_end_to_end.py` (`test_local_spark_job`, `test_minio_pipeline`) | **Done** | Raw -> curated -> quality report -> cube, counts compared; the MongoDB load of the sample is tested in `test_database_load.py`. |
| 14 Testing | At least one test that intentionally failed to show the quality gate works | `test_end_to_end.py::test_quality_gate_stops_bad_data`; docs/test_evidence.md section 2 | **Done** | 10 % bad rows -> exit code 4; the output of the test failing with the gate switched off is recorded. |
| 14 Testing | Short record of defects found and corrected | docs/test_evidence.md section 3 (13 defects) | **Done** | – |

## Optional in the brief, done

| Brief section | What the brief asks | Where it is in the project | Status | Note |
|---|---|---|---|---|
| 9.3 Enrichment | Enrich with one public source (state population) | `database/reference/state_population.json`; `queries.complaints_by_state` (M6) | **Done** | Source: U.S. Census Bureau, 2020 Census, apportionment Table 2 (resident population on 1 April 2020); the URL is in the file. Join key: the 2-letter `state` code. Purpose: complaints per 100,000 residents (Q4), so large states are not simply first; 50 states + DC only. Usage basis: U.S. Census Bureau tables are U.S. government works, free to reuse (public domain); the repository did not write this down before this table. |

## Extra work by the team (not asked by the brief)

| Area | What we added | Where | Evidence |
|---|---|---|---|
| Collection | Three acquisition routes in order: API, official bulk file URL, local inbox file | `ingestion/scheduler.py`, `historical_load.py` (`CFPB_LOCAL_ZIP`) | Keeps the daily run working while the API is blocked. |
| Collection | Conditional download: HEAD / If-None-Match / If-Modified-Since; unchanged file is not downloaded | `historical_load.remote_validators`, `download_zip` | Tests `test_head_*`, `test_get_304_not_modified_is_unchanged`. |
| Collection | Download resumes after a dropped connection (HTTP Range) and retries an incomplete file | `historical_load.download_zip` | Tests `test_download_resumes_after_dropped_connection`, `test_download_retries_on_incomplete_file_and_gives_up`. |
| Collection | A second file on the same day gets its own name | `complaints-<sha8>.csv.zip` | Test `test_second_file_on_the_same_day_gets_its_own_name`. |
| Raw layer | Snapshot retention: keep the newest 2 snapshots (with their companions) | `historical_load.apply_retention` (`RAW_SNAPSHOT_KEEP`) | Tests `test_retention_*`. |
| Raw layer | Backfill command for the manifest and extracted copy of an existing snapshot | `python -m ingestion.historical_load --backfill-manifest` | Used on 2026-12-03 for the 2026-11-28 snapshot. |
| Operations | Daily scheduler service with heartbeat health check | `scheduler` service, `PIPELINE_RUN_AT` (02:00 UTC) | – |
| Operations | Quality-gate exit code 4 (and 3 = blocked) read by the scheduler | `spark_job.EXIT_QUALITY_GATE`, `scheduler.py` | Test `test_exit_codes_3_and_4_mean_something_only_for_their_steps`. |
| Operations | Pending flag: after a failed day the next run catches up even if the file is unchanged | `state/pipeline_pending.json` (`scheduler.py`) | Tests `test_failed_process_keeps_pending_*`. |
| Operations | Unchanged file -> the heavy steps (Spark, load, aggregates) are skipped | `scheduler.py` | Test `test_unchanged_snapshot_skips_heavy_steps`. |
| Operations | Health checks on every service | `docker-compose.yml`, `dashboard/Dockerfile` (minio, mongodb, pipeline, scheduler, dashboard) | – |
| Processing | Failed quality gate leaves the previous curated layer and cube untouched | `spark_job.py` (writes only after the gate passes) | – |
| Processing | Cube reconciliation: the Spark cube must add up to the curated row count | `quality.cube_summary`, check `cube_reconciled` | Test `test_quality_gate_fails_when_cube_does_not_reconcile`. |
| Processing | Sample runs can never overwrite the real curated layer | `spark_job --sample` needs `--output-base` | Test `test_sample_run_refuses_the_real_bucket`. |
| Serving | Loader sync deletes complaints the CFPB removed, with a 1 % safety limit | `load_mongo.py` (`DEFAULT_MAX_DELETE_SHARE = 0.01`) | Tests `test_sync_removes_complaints_missing_from_curated`, `test_sync_safety_limit_blocks_large_delete`. |
| Serving | MongoDB schema validator ($jsonSchema) on `complaints` | `load_mongo.py` | Tests `test_validator_*`. |
| Serving | Atomic swap of aggregate collections (readers never see a half-built collection) | `aggregates._swap_collection` (`<name>__tmp` renamed over) | Test `test_failed_cube_read_keeps_the_previous_collection`. |
| Serving | Load history in `load_runs` (inserted, matched, rejected, deleted, duration) | `load_mongo.py`; Data quality page | – |
| Analysis | Eight questions instead of five, plus the three common measures | docs/questions.md | – |
| Analysis | Written metric rules R1-R6 (window, empty values, small groups, limitations note) | docs/metrics.md | – |
| Analysis | Small-group rule: no shares for groups under 100 complaints | `MIN_GROUP_SIZE` (R5) in queries and pages | – |
| Analysis | Notebook findings written from the data and cross-checked with the dashboard collections and the Spark cube | `analytics/analysis.ipynb` (sections 5 and 6) | – |
| Dashboard | CSV download of the tables | `dashboard/common.py::download` | – |
| Dashboard | State scope on the Responses page and one-state comparison on the States page | `3_Responses.py`, `2_States.py` | – |
| Dashboard | Data quality page with raw files, rows through the layers and run history | `dashboard/pages/4_Data_quality.py` | – |
| Dashboard | Project scope page: what the brief required and what we added | `dashboard/pages/6_Project_scope.py` | – |
| Documentation | Study guide (self-contained HTML) | `docs/project_guide.html` | – |
| Documentation | Interactive demo page | `docs/demo.html` | – |
| Documentation | Presentation script (Word) | `docs/presentation_script.docx` | – |
| Documentation | Test evidence document | `docs/test_evidence.md` | – |
| Documentation | Performance and index evidence | `docs/performance.md`, `database/index_evidence.py` | – |
| Documentation | Synthetic sample generator for when the real download is blocked | `ingestion/make_synthetic_sample.py` | – |

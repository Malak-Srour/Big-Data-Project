# Architecture

Batch data platform for CFPB "Debt collection" complaints. Everything runs on one machine
with Docker Compose. No streaming, no cluster, no ML/NLP.

```mermaid
flowchart LR
    subgraph Sources
        API[CFPB CCDB API<br/>incremental]
        ZIP[CFPB bulk file complaints.csv.zip<br/>whole database, republished daily]
        INBOX[local inbox<br/>data/complaints.csv.zip]
    end
    subgraph pipeline[pipeline / scheduler containers: Python 3.11 + Java 17 + PySpark 3.5.9]
        SCH[scheduler.py<br/>daily at PIPELINE_RUN_AT]
        AC[api_collector.py]
        HL[historical_load.py<br/>full load + daily snapshot]
        SJ[spark_job.py<br/>filter, clean, validate, dedupe,<br/>derive fields, monthly cube]
        LM[load_mongo.py<br/>upsert + sync, indexes, validator]
        AG[aggregates.py<br/>dashboard collections]
    end
    subgraph MinIO[MinIO bucket cfpb]
        RAW[(raw/)]
        CUR[(curated/)]
        CUBE[(aggregates/<br/>monthly_cube)]
        QUA[(quarantine/)]
        QLT[(quality/)]
        ST[(state/<br/>high-water mark, run logs)]
    end
    MDB[(MongoDB 7<br/>database cfpb)]
    DASH[Streamlit dashboard :8501]
    NB[analysis.ipynb]

    SCH -.runs.-> AC & HL & SJ & LM & AG
    API --> AC --> RAW
    ZIP --> HL
    INBOX --> HL
    HL --> RAW
    AC <--> ST
    HL --> ST
    RAW --> SJ
    SJ --> CUR & CUBE & QUA & QLT
    CUR --> LM --> MDB
    MDB --> AG --> MDB
    QLT --> AG
    CUBE --> AG
    RAW -. object list .-> AG
    MDB --> DASH
    MDB --> NB
```

## Services (docker-compose.yml)

| Service | Image | Role |
|---|---|---|
| `minio` | `pgsty/minio` (pinned release) | S3-compatible object store, bucket `cfpb` (volume `minio-data`) |
| `minio-init` | `pgsty/mc` | One-shot: creates the bucket and the prefixes `raw/ curated/ quarantine/ quality/ state/` (each with an empty `.keep` object), then exits. `aggregates/` is created by the first Spark run |
| `mongodb` | `mongo:7.0.45` | Serving database (volume `mongo-data`) |
| `pipeline` | `cfpb-platform/pipeline:0.1.0` (root `Dockerfile`) | Idle container (`sleep infinity`) for manual runs: `make ingest`, `make pipeline`, tests, notebook. The repo is mounted at `/workspace` |
| `scheduler` | same image | `python -m ingestion.scheduler`: runs the daily batch once a day at `PIPELINE_RUN_AT` (UTC, default 02:00) |
| `dashboard` | `cfpb-platform/dashboard:0.1.0` (`dashboard/Dockerfile`) | Streamlit on port 8501 (`DASHBOARD_PORT`) |

Note: `pipeline` and `scheduler` are two containers of the same image. There is no lock
between them, so do not start `make pipeline` close to `PIPELINE_RUN_AT`.

## Layers

| Layer | Location | Format | Written by | Content |
|---|---|---|---|---|
| Raw (bulk) | `cfpb/raw/historical/ingest_date=YYYY-MM-DD/complaints.csv.zip` (a second, different file on the same day: `complaints-<sha8>.csv.zip`) | ZIP, as downloaded | `historical_load.py` | Whole CFPB database (all products). Object metadata: `sha256`, `source`, `run_id`, and for URL downloads `source-etag`, `source-last-modified`, `source-content-length`. Only the newest `RAW_SNAPSHOT_KEEP` (default 2) are kept |
| Raw (bulk), companions | `.../ingest_date=YYYY-MM-DD/complaints.csv.gz` and `.../manifest.json` (same-day second file: `complaints-<sha8>.csv.gz`, `manifest-<sha8>.json`) | gzip CSV; JSON | `historical_load.py` (or `--backfill-manifest` for a snapshot stored before these files existed) | The **extracted copy**: the CSV inside the ZIP, gzip-compressed (the plain CSV is about 5.9 GB; gunzip gives it back byte for byte). The **manifest**: source URL, route, download time, ZIP and CSV sizes and SHA-256, total rows (19,514,116 on 2026-11-28), Debt collection rows (1,248,220), newest date received, HTTP validators, run id. Removed together with their ZIP by retention |
| Raw (API) | `cfpb/raw/api/ingest_date=YYYY-MM-DD/run_id=<id>/page_00001.json` | JSON, exact bytes of each response | `api_collector.py` | 100 records per page, one day at a time |
| Curated | `cfpb/curated/complaints/year=YYYY/month=M/` | Parquet | `spark_job.py` | Debt collection only, typed, cleaned, one row per `complaint_id` (contract: `processing/schema.py` `CURATED_SCHEMA`). Derived fields: `year`, `month`, `year_month` (`YYYY-MM`) and `processing_lag_days` (days from `date_received` to `date_sent_to_company`: the CFPB routing time, **not** company resolution time) |
| Aggregates (Spark) | `cfpb/aggregates/monthly_cube/` | Parquet | `spark_job.py` (`transform.monthly_cube`) | The **monthly cube**: curated rows summed per `year_month`, `state`, `issue`, `sub_product`, `submitted_via` (complaints, timely counts, one count per response category, `lag_sum`, `lag_n`): 206,708 rows on 2026-12-03. Written only after the quality gate passed; the report checks that the cube's complaints add up to the curated rows |
| Quarantine | `cfpb/quarantine/run_id=<id>/` | Parquet | `spark_job.py` | Rejected rows + `reason` (only written when there are rejected rows) |
| Quality | `cfpb/quality/run_id=<id>.json` | JSON | `spark_job.py` (`processing/quality.py`) | Data-quality report per Spark run |
| State | `cfpb/state/high_water_mark.json`, `cfpb/state/run_logs/<step>/<run_id>.json`, `cfpb/state/pipeline_pending.json` | JSON | `ingestion/common/state.py`, `ingestion/scheduler.py` | Latest `date_received` already in the raw layer; one run log per run of `historical_load`, `api_collector`, `spark_job` and `scheduler`; the pending flag exists while new raw data has not yet gone through process + load + aggregate |
| Serving | MongoDB database `cfpb` | Documents | `load_mongo.py`, `aggregates.py` | See below |

The MongoDB loader and the aggregate builder do not write MinIO run logs; the loader records
each run in the MongoDB collection `load_runs`.

## Serving layer (MongoDB)

Database `cfpb` (`MONGO_DB`).

| Collection | Content | Written by | Read by |
|---|---|---|---|
| `complaints` | One document per complaint, `_id` = `complaint_id` (1,246,312 on 2026-11-28). Retired always-null columns and the Parquet partition columns are not stored; lineage is in `_meta` | `load_mongo.py` | Query functions (notebook, aggregates) |
| `load_runs` | One document per load: run id, source, times, rows read / inserted / matched / modified / rejected, `stale_found` / `deleted` (sync), status (`success`, `partial`, `failed`) | `load_mongo.py` | Dashboard "data last updated", Data quality page |
| `agg_issue`, `agg_sub_issue` | Q1 shares (+ the denominators and null counts on every row) | `aggregates.py` | Sub-issues page |
| `agg_sub_issue_monthly` | Q2 monthly count and share of the month, top 5 sub-issues | `aggregates.py` | Sub-issues page |
| `agg_issue_by_sub_product` | Q3 issue share per type of debt | `aggregates.py` | Sub-issues page |
| `agg_state` | Q4 count and per 100,000 residents per state | `aggregates.py` | States page, Home |
| `agg_state_issue_mix` | Q5 issue share state vs national | `aggregates.py` | States page |
| `agg_response` | Q6 response shares and relief, national row + one row per state | `aggregates.py` | Responses page, Home |
| `agg_timely` | Q7 timely rate overall / per state / per month (field `by`) | `aggregates.py` | Responses page, Home |
| `agg_response_by_issue` | Q8 response shares and relief per issue | `aggregates.py` | Responses page |
| `agg_overview` | One document of headline numbers (incl. `newest_date_received`) | `aggregates.py` | Home, every page's "data last updated" line |
| `agg_monthly`, `agg_yearly` | CM1: complaints per month with month-on-month and year-on-year change (113 months); per year with `complete_year` and monthly average (10 years) | `aggregates.py` | Volume, channel & lag page, Home |
| `agg_channel`, `agg_channel_yearly` | CM2: share per submission channel (6 channels), and per year (60 rows) | `aggregates.py` | Volume, channel & lag page, Home |
| `agg_lag`, `agg_lag_monthly` | CM3: processing lag (one document: mean, median, p90, max, same day / 1 day / 7 days shares) and per month (113 rows) | `aggregates.py` | Volume, channel & lag page, Home |
| `agg_cube_monthly` | The Spark monthly cube loaded from MinIO `aggregates/monthly_cube/` (206,708 documents, flag `in_window`, index on `year_month`) | `aggregates.py` (`build_cube`) | Explorer page (filters) |
| `quality_reports` | Copy of the Spark quality reports from MinIO `quality/`, `_id` = run id | `aggregates.py` | Data quality page, Home |
| `raw_manifest` | One document per object under MinIO `raw/`: name, kind, size, last modified, stored metadata. `_id` = object name | `aggregates.py` | Data quality page ("Raw layer files") |

All `agg_*` documents carry `window_start`, `window_end` (exclusive) and `built_at`. The
dashboard reads only the pre-aggregated collections (`agg_*`, `quality_reports`, `load_runs`,
`raw_manifest`), never `complaints` and never the raw layer. All `agg_*` collections except
the cube are built by MongoDB aggregation pipelines (the functions of `database/queries.py`);
the cube is built by Spark and only copied into MongoDB.

**Indexes on `complaints`** (`database/load_mongo.py` → `create_indexes`, idempotent, run on
every load): one per access pattern of the questions in [`questions.md`](questions.md).
Compound indexes put the equality field first and `date_received` last, because every query
filters the analysis window as a date range.

| Index | Supports |
|---|---|
| `_id` (automatic, unique) | Idempotent upserts on `complaint_id` |
| `date_received` | Analysis window for all questions; monthly trends (Q2, Q7) |
| `state, date_received` | State counts, issue mix and timeliness by state (Q4, Q5, Q7) |
| `issue, sub_issue, date_received` | Issue / sub-issue breakdowns (Q1, Q2, Q5, Q8); also serves queries on `issue` alone |
| `sub_product, date_received` | Issue mix by type of debt (Q3) |
| `company_response, date_received` | Response categories, relief rate (Q6, Q8) |
| `company` | Drill-down by company only (no company ranking) |

`load_runs` has an index on `finished_at` (descending) to find the latest load.

**Schema validator**: a `$jsonSchema` validator on `complaints` rejects documents that break
the data contract: `_id`, `date_received` and `product` are required; `product` must be
"Debt collection"; `state` must be a 2-letter upper-case code; `timely` must be a boolean;
dates must be real dates. Empty values are allowed as `null`.

## Quality gate (Spark job)

Every Debt collection row is checked by the rules in `processing/transform.py`
(`malformed_row`, `missing_complaint_id`, `missing_date_received`, `sent_before_received`,
`unknown_state`). Failing rows go to `quarantine/` with all failed reasons. If more than
**5%** of the rows are quarantined (`--max-quarantine-share`, default 0.05), the job writes
the quality report and the quarantine, but **does not overwrite `curated/`** (the previous
good version stays) and ends with exit code 4 (the scheduler records `quality_gate_failed`
and stops the run). Real runs: 1,906 of 1,243,359 rows
quarantined on 2026-11-22 and 1,908 of 1,248,220 on 2026-11-28 (0.15% both times), gate passed.

## The daily incremental run

The `scheduler` service wakes up at `PIPELINE_RUN_AT` and runs `PIPELINE_STEPS`
(default `collect,process,load,aggregate`). Each step is a separate process
(`python -m ...`), so Spark gets a fresh JVM each time. `make pipeline` runs the same thing
once, immediately, in the `pipeline` container. Each step's output is streamed line by line
into the scheduler's log while it runs.

```mermaid
sequenceDiagram
    autonumber
    participant S as scheduler
    participant C as api_collector
    participant H as historical_load (snapshot)
    participant M as MinIO
    participant K as spark_job
    participant L as load_mongo
    participant A as aggregates
    participant D as MongoDB

    S->>C: collect
    C->>M: read state/high_water_mark.json
    C->>C: GET API pages, one day at a time (mark - 3 days .. today)
    alt API answers 200
        C->>M: raw/api/.../page_*.json, advance mark
        C-->>S: succeeded (or "unchanged" if 0 pages)
    else API answers 403
        C-->>S: blocked (exit 3)
        Note over S,H: PIPELINE_SNAPSHOT_FALLBACK=true
        S->>H: snapshot
        H->>H: HEAD, then conditional GET (If-None-Match / If-Modified-Since)
        alt same ETag / Last-Modified as newest raw snapshot, or 304
            H-->>S: unchanged (no body downloaded)
        else new file
            H->>H: stream to disk (retries, Range resume, size check), SHA-256
            H->>M: raw/historical/ingest_date=.../complaints.csv.zip (+ metadata), .csv.gz, manifest.json, retention, mark
            H-->>S: succeeded
        else URL blocked or failed
            H->>H: use local inbox data/complaints.csv.zip (SHA-256 vs raw layer)
            H-->>S: succeeded / unchanged / blocked (no inbox file)
        end
    end
    opt an ingestion step succeeded (new raw data)
        S->>M: write state/pipeline_pending.json
    end
    alt nothing new, no state/pipeline_pending.json and no --force
        S->>S: process, load, aggregate = skipped (reason in the run log)
    else new data (or pending from an earlier failed run)
        S->>K: process
        K->>M: read newest snapshot + all API pages
        K->>M: quality/, quarantine/, curated/ + aggregates/monthly_cube/ (if gate passed)
        S->>L: load
        L->>M: read curated/
        L->>D: upsert complaints, delete the ones no longer curated, record load_runs
        S->>A: aggregate
        A->>D: read complaints, swap agg_* collections
        A->>M: read quality/, the raw/ object list + manifests, aggregates/monthly_cube/
        A->>D: quality_reports, raw_manifest, agg_cube_monthly
        S->>M: all three succeeded: delete state/pipeline_pending.json
    end
    S->>M: state/run_logs/scheduler/<run_id>.json
```

Outcome table (default steps, "snapshot" = URL, else local inbox):

| collect | snapshot | process, load, aggregate | run |
|---|---|---|---|
| succeeded | not run | run | ok |
| unchanged (0 pages) | not run | skipped, unless `--force` | ok |
| blocked | succeeded (new file) | run | ok |
| blocked | unchanged (same file) | skipped, unless `--force` | ok |
| blocked | blocked (URL refused, no inbox file) | not run | failed |
| blocked | failed | not run | failed |
| blocked, fallback off | not run | not run | failed |
| failed | not run | not run | failed |

"Skipped" never happens while `state/pipeline_pending.json` exists: the scheduler writes it
when `collect` or `snapshot` brings new data and deletes it only when process, load and
aggregate all succeeded in one run. So if a heavy step fails on a day with a new file, the
next run catches up even if its file is unchanged.

Same-day uploads: a second, different snapshot on the same UTC day is stored as
`ingest_date=YYYY-MM-DD/complaints-<sha8>.csv.zip`. "Newest snapshot" (Spark input,
retention, the next "nothing new" check) = newest `ingest_date=` folder, then newest
upload time.

Measured on our network (2026-11-28): the API answers 403 to every request; the bulk file
host answers 403 to HEAD but 200 to GET, so the daily run works automatically through the
bulk file (~373 MB when the file changed). The "nothing new" check is then done on the
headers of the conditional GET, before the body is read.

## Failure and retry behaviour per step

The scheduler stops at the first step that ends `failed`, `blocked` or
`quality_gate_failed`; later steps do not run. Exit codes as read by the scheduler: `3` =
`blocked` (only from `collect` / `snapshot`), `4` = `quality_gate_failed` (only from
`process`), any other non-zero = `failed`. One failed day does not stop the scheduler
loop: the next try is the next day at `PIPELINE_RUN_AT` (there is no retry on the same
day; run `make pipeline` by hand).

| Step | Retries | On failure |
|---|---|---|
| `collect` | Network errors, HTTP 429 and 5xx: up to 5 attempts, exponential backoff (2 s, 4 s, ...), honours `Retry-After` | HTTP 403 → exit 3 "blocked" (never retried, client never disguised). Other HTTP status or no high-water mark → exit 2. The high-water mark moves **only** when the whole run succeeded. Pages saved before the error stay in `raw/api/` and are deduplicated later |
| `snapshot` | Network errors, 429 and 5xx: `CFPB_DOWNLOAD_ATTEMPTS` (default 5) attempts, backoff 5 s, 10 s, ...; after a broken connection the next attempt asks only for the missing bytes (HTTP Range + If-Range); size checked against Content-Length | URL refused or failed → local inbox file. No inbox file → exit 3 (blocked) or 2 (failed). Nothing is uploaded, nothing is deleted |
| `process` | none | Exception → non-zero exit, curated layer of the last good run stays. Quality gate failed → exit 4 (`quality_gate_failed`), curated not overwritten. The unzipped snapshot is kept in `SPARK_STAGE_DIR/<sha256>/` for the next run; older staging folders are deleted |
| `load` | none | Batches of 1,000 upserts, `ordered=False`: one bad document does not stop the batch. Documents refused by the validator → status `partial`, exit 1 (and no sync). Sync would delete more than `LOAD_MAX_DELETE_SHARE` of the collection → nothing deleted, status `partial` with a `message`, exit 1. Any error → `load_runs` document with status `failed` |
| `aggregate` | none | Builders that need MinIO (`quality`, `raw_manifest`, `cube`) are skipped with a message if MinIO is down; the others still run. A failed cube read keeps the old `agg_cube_monthly`. Any other error stops the step |

Every MinIO-side step writes a run log with status `succeeded` / `failed` and the error
(`state/run_logs/<step>/<run_id>.json`). The scheduler's own run log lists each step's
result and the notes (fallback used, steps skipped and why, pending flag found / set /
kept / cleared).

## Idempotency (safe to re-run)

| Step | Why re-running is safe |
|---|---|
| Historical load / snapshot | The SHA-256 of the file is compared with the `sha256` metadata of every raw snapshot: same bytes → no upload, result `unchanged`. For URL downloads the HTTP validators (ETag / Last-Modified) are checked first, so an unchanged file is not even downloaded. The high-water mark only moves forward |
| API collector | Each run writes under its own `run_id=` folder. The 3-day overlap re-reads some complaints on purpose; the duplicates are removed by the Spark dedupe |
| Spark job | Full recompute from the raw layer on every run (newest snapshot + all API pages), dedupe on `complaint_id` (latest ingestion wins, API before historical on ties), `curated/` and the monthly cube overwritten. Same raw → same curated and the same cube |
| MongoDB load | `ReplaceOne(..., upsert=True)` on `_id` = `complaint_id`: a second load of the same data inserts nothing. Then the sync deletes the documents whose `_meta.load_run_id` is not this load's (no longer in the curated layer); a second run finds none. Indexes and validator are created idempotently |
| Aggregates | Each collection is built in `<name>__tmp` and renamed over the old one (`dropTarget=True`), so readers never see a half-built collection. `quality_reports` is upserted on run id |

Known limitations:

- `curated/` and `aggregates/monthly_cube/` are overwritten in place (not an atomic swap),
  so a Spark crash in the middle of the final write can leave them incomplete until the next
  good run.
- The loader's sync (deleting complaints that left the curated layer) is protected only by
  a share limit (`LOAD_MAX_DELETE_SHARE`, default 1%): a broken read that loses fewer rows
  than that would delete them. A larger delete is refused and must be checked by hand.
- There is no lock between the `scheduler` container and a manual `make pipeline` (or
  `make process`) in the `pipeline` container: do not start one while the other runs.

## Design decisions

- **Batch + scheduled incremental only**: no streaming, ML or NLP (course scope).
- **Plain Python scheduler** instead of cron/Airflow: no extra software, logs in
  `docker compose logs scheduler`, health = heartbeat file.
- **Spark local mode**: the debt collection subset fits on one machine; no cluster to operate.
- **Explicit schema**: reproducible types; malformed rows are detected, not silently cast.
  The header names are checked (`enforceSchema=false`).
- **Three acquisition routes** (API → bulk file URL → local inbox): the API refuses our
  client, the bulk file contains the same complaints.
- **Pre-aggregated collections** for the dashboard: pages stay fast because they never scan
  the 1.25M complaints.
- **One Spark-built cube for the filters**: the per-question collections answer fixed
  questions; the Explorer needs any combination of month range, state, issue, type of debt
  and channel. Spark sums the curated rows once per combination (additive measures only), so
  the dashboard can filter by summing rows. Medians and percentiles are not additive: they
  come only from the MongoDB queries.
- **Extracted copy stored gzip-compressed**: the plain CSV is about 5.9 GB; gzip keeps it at
  about 373 MB with the exact bytes recoverable, and its SHA-256 is in the manifest.
- **MinIO image**: MinIO Inc. stopped publishing community Docker images and binaries in 2025
  (`minio/minio` and `minio/mc` can no longer be pulled). We use `pgsty/minio` / `pgsty/mc`,
  the Pigsty project's maintained build of the same open-source code, pinned by release tag.

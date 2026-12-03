# Public Banking Complaints Data Platform

University project – **Big Data Frameworks (020IABDM2)**.
**Option 4 – Debt collection:** a batch data platform built on the
[CFPB Consumer Complaint Database](https://www.consumerfinance.gov/data-research/consumer-complaints/),
limited to complaints where `Product = "Debt collection"`.

The platform downloads the complaints, keeps an untouched copy in object storage (MinIO),
cleans and checks them with PySpark, loads them into MongoDB, and shows the answers to
8 analytical questions and the course's common measures (volume by month and year,
submission channel, processing lag) in a Streamlit dashboard and an analysis notebook.
Everything runs on one laptop with Docker Compose. A scheduler service repeats the pipeline
once a day.

> **Status:** all steps work on the real data. First load (2026-11-22): 1,243,359 Debt
> collection rows → 1,241,453 curated → 1,241,453 in MongoDB. Incremental daily run
> (2026-11-28, new CFPB file): 1,248,220 rows → 1,908 quarantined (0.15%) → 1,246,312
> curated → 1,246,312 in MongoDB (in sync: 81 complaints that CFPB removed were deleted).
> Full forced run with the new fields (2026-12-03, same CFPB file): extracted copy +
> `manifest.json` added to the snapshot, 1,248,220 rows → 1,908 quarantined → 1,246,312
> curated = 1,246,312 in MongoDB = the sum of the Spark monthly cube (206,708 rows).
> Measured timings: [docs/performance.md](docs/performance.md).

## Scope (Option 4)

| | |
|---|---|
| **Data** | CFPB complaints, `Product = "Debt collection"` |
| **Sources** | Full history: [complaints.csv.zip](https://files.consumerfinance.gov/ccdb/complaints.csv.zip) (republished every day) · Incremental: [CCDB API](https://cfpb.github.io/api/ccdb/api.html) · [Field reference](https://cfpb.github.io/api/ccdb/fields.html) |
| **Analytical focus** | A. Sub-issue breakdown · B. Regional (state) variation · C. Company response categories |
| **Processing style** | Batch + scheduled incremental ingestion. **No** streaming, ML or NLP |

**Study guide** for the presentation: [docs/project_guide.html](docs/project_guide.html) (open the downloaded file in a browser; works offline).

**Slides** for the presentation: [docs/demo.html](docs/demo.html) (animated diagrams and the 8 answers; arrow keys or Space to step, `P` present mode, `F` full screen; works offline).

Questions: [docs/questions.md](docs/questions.md) · Metrics: [docs/metrics.md](docs/metrics.md) ·
Fields: [docs/data_dictionary.md](docs/data_dictionary.md) ·
Architecture: [docs/architecture.md](docs/architecture.md) · Demo: [docs/demo_script.md](docs/demo_script.md) ·
**What the course brief required and what we added:** [docs/brief_coverage.md](docs/brief_coverage.md)

> **Limitations.** Published complaints only; counts do not measure company quality,
> market share or the true prevalence of problems.

## Architecture

```mermaid
flowchart LR
    API[CFPB API<br/>incremental] --> COL
    ZIP[CFPB bulk file<br/>complaints.csv.zip] --> HL
    INBOX[local inbox<br/>data/complaints.csv.zip] --> HL
    subgraph pipeline[pipeline + scheduler containers]
        COL[api_collector.py]
        HL[historical_load.py<br/>full load + daily snapshot]
        SPK[spark_job.py<br/>PySpark local mode]
        LOAD[load_mongo.py]
        AGG[aggregates.py]
    end
    COL -->|raw/api/| MINIO[(MinIO bucket cfpb<br/>raw/ curated/ aggregates/<br/>quarantine/ quality/ state/)]
    HL -->|raw/historical/<br/>ZIP + csv.gz + manifest| MINIO
    MINIO -->|raw/| SPK
    SPK -->|curated/ aggregates/monthly_cube/<br/>quarantine/ quality/| MINIO
    MINIO -->|curated/| LOAD
    LOAD -->|complaints, load_runs| MONGO[(MongoDB 7<br/>database cfpb)]
    MONGO --> AGG
    MINIO -->|quality/, raw/ list,<br/>monthly cube| AGG
    AGG -->|agg_*, quality_reports,<br/>raw_manifest| MONGO
    MONGO --> DASH[Streamlit dashboard :8501]
    MONGO --> NB[analysis.ipynb]
```

The daily batch (`ingestion/scheduler.py`) runs: **collect** (API) → **process** (Spark) →
**load** (MongoDB) → **aggregate** (small collections for the dashboard). The CFPB API
answers HTTP 403 to our client, so the scheduler falls back to the daily bulk file, and if
that is refused too, to a file you put in the local inbox. If nothing new arrived, the heavy
steps are skipped. Details and the failure behaviour: [docs/architecture.md](docs/architecture.md).

## Team roles

| Role | Responsibilities |
|---|---|
| Data acquisition + data engineering | Historical download, API collector, scheduling, run logs, MinIO raw layer, Spark job, deduplication, data quality, quarantine |
| Database + analytics + visualisation | MongoDB schema, loading, indexes, queries, aggregates, analysis notebook, Streamlit dashboard, documentation |
| Both | Integration, testing, demonstration |

Per-person plans and logs are in [`docs/`](docs/) (`work_plan_*.md`, `contribution_log_*.md`).

## Prerequisites

- **Docker Desktop** (or Docker Engine) with **Compose v2** (`docker compose version`).
  Give Docker about 4 GB RAM and keep **at least 15 GB free disk**: the bulk ZIP is
  ~370 MB, it is kept twice in MinIO, and Spark unzips it (several GB) to a staging folder.
- **GNU make** (optional): preinstalled on macOS/Linux. On Windows: `winget install ezwinports.make`,
  or WSL, or use the `docker compose` commands in the table [below](#make-commands).
- **git**. No local Python or Java needed: everything runs in containers.
- Free ports: 9000, 9001, 27017, 8501 (all can be changed in `.env`).

## Quick start (fresh clone)

```bash
git clone <repo-url> && cd <repo-folder>
cp config/.env.example .env      # then edit .env: set your own users and passwords
docker compose up -d --build     # = make up. First build: several minutes
docker compose ps                # wait until minio, mongodb, pipeline, dashboard are "healthy"
```

Then fill the platform with data. On a fresh clone the raw layer is empty, so the first run
must start with the bulk file (the API collector needs the high-water mark that the
historical load writes):

```bash
# 1. Historical load: full ZIP -> MinIO raw/historical/   (~200 s from a local file)
make ingest                              # downloads complaints.csv.zip from CFPB
make ingest ZIP=data/complaints.csv.zip  # or: a copy you downloaded in a browser into data/

# 2. Spark -> MongoDB -> aggregates (the three heavy steps, in order, stop at the first failure)
docker compose exec -T pipeline python -m ingestion.scheduler --once --steps process,load,aggregate
```

Step 2 takes about 35–40 minutes on a laptop (Spark 12–22 min, MongoDB load 12–19 min,
aggregates 2–4 min; see `docs/performance.md`). After that, `make pipeline` runs the normal daily batch once
(it skips the heavy steps when nothing new arrived).

Open:

| What | URL | Login |
|---|---|---|
| Dashboard | <http://localhost:8501> (or `DASHBOARD_PORT`) | none |
| MinIO console | <http://localhost:9001> (or `MINIO_CONSOLE_PORT`) | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` from `.env` |
| MongoDB (e.g. Compass) | `mongodb://<user>:<password>@localhost:27017/?authSource=admin` | `MONGO_INITDB_ROOT_USERNAME` / `MONGO_INITDB_ROOT_PASSWORD` |

The dashboard home page shows **🟢 MongoDB connected** and the headline numbers.

## Services and ports

| Service | Host port (`.env` variable) | Purpose | Health check |
|---|---|---|---|
| `minio` | 9000 API (`MINIO_API_PORT`), 9001 console (`MINIO_CONSOLE_PORT`) | Object storage: raw, curated, quarantine, quality, state | `/minio/health/live` |
| `minio-init` | – (runs once, then exits) | Creates bucket `cfpb` and its 5 prefixes | exits with code 0 |
| `mongodb` | 27017 (`MONGO_HOST_PORT`) | Serving database `cfpb` | `mongosh ping` (30 s timeout, 60 s start period) |
| `pipeline` | – (`make shell`) | Python 3.11 + Java 17 + PySpark 3.5.9: ingestion, Spark, loading, tests, notebook | `java -version` + imports |
| `scheduler` | – | Same image; runs the daily batch at `PIPELINE_RUN_AT` (UTC) | heartbeat file younger than 3 min |
| `dashboard` | 8501 (`DASHBOARD_PORT`) | Streamlit dashboard | `/_stcore/health` |

Inside the Docker network the services always use the default ports (e.g. `mongodb:27017`).

## Make commands

`make help` lists them. Windows without make: use the right-hand column.

| Command | What it does | Without make |
|---|---|---|
| `make up` | Build images and start all services in the background | `docker compose up -d --build` |
| `make down` | Stop and remove containers. **Data volumes are kept** | `docker compose down` |
| `make reset` | Stop everything **and delete the MinIO + MongoDB volumes** (all data lost) | `docker compose down -v --remove-orphans` |
| `make logs` | Follow the logs of all services (Ctrl+C to stop) | `docker compose logs -f --tail=100` |
| `make ps` | Service status and health | `docker compose ps` |
| `make test` | Full test suite in the pipeline container | `docker compose exec -T pipeline pytest -v tests` |
| `make test-dashboard` | Dashboard tests in the dashboard container: Explorer logic + every page with data, with an empty database and with MongoDB down (`streamlit.testing`) | `docker compose exec -T dashboard pytest -v tests/test_dashboard_logic.py tests/test_dashboard_pages.py` |
| `make test-unit` | All tests except `test_smoke.py` (see [tests/README.md](tests/README.md): several still need MongoDB/MinIO/Spark, so keep the stack up) | `docker compose exec -T pipeline pytest -v tests --ignore=tests/test_smoke.py` |
| `make sample` | Rebuild `tests/sample/sample.csv` (5,000 rows). `ZIP=data/complaints.csv.zip` for a local copy | `docker compose exec -T pipeline python ingestion/make_sample.py [data/complaints.csv.zip]` |
| `make ingest` | Historical load: full ZIP → `raw/historical/` (`ZIP=...` for a local file) | `docker compose exec -T pipeline python -m ingestion.historical_load [data/complaints.csv.zip]` |
| `make snapshot` | Daily bulk snapshot: CFPB URL (with "nothing new" check), else the local inbox | `docker compose exec -T pipeline python -m ingestion.historical_load` |
| `make collect` | API collection → `raw/api/` from the high-water mark (`SINCE=YYYY-MM-DD` for a start day) | `docker compose exec -T pipeline python -m ingestion.api_collector [--since YYYY-MM-DD]` |
| `make process` | Spark job: raw → curated + quarantine + quality report | `docker compose exec -T pipeline python -m processing.spark_job` |
| `make process-sample` | Spark job on the dev sample only (no API pages) → local folder `data/local_run/`; the real curated layer is not touched (`--sample` without `--output-base` is refused) | `docker compose exec -T pipeline python -m processing.spark_job --sample --no-api --output-base data/local_run` |
| `make pipeline` | The daily batch once now: collect (snapshot if blocked) → process → load → aggregate. `FORCE=1` never skips | `docker compose exec -T pipeline python -m ingestion.scheduler --once [--force]` |
| `make notebook` | Run the analysis notebook top to bottom and save its outputs (~3 min) | `docker compose exec -T pipeline jupyter execute analytics/analysis.ipynb --inplace --timeout=1800` |
| `make shell` | Bash shell in the pipeline container | `docker compose exec pipeline bash` |

Three steps have no make target:

| Step | Command |
|---|---|
| Load curated → MongoDB | `docker compose exec -T pipeline python -m database.load_mongo` (`--source sample` for the dev sample) |
| Build dashboard collections | `docker compose exec -T pipeline python -m database.aggregates` |
| Add the extracted copy (`complaints.csv.gz`) and `manifest.json` to the newest snapshot already in MinIO (for a snapshot stored before these files existed; no new download, ~12 min) | `docker compose exec -T pipeline python -m ingestion.historical_load --backfill-manifest` |

## Runbook

The everyday operations in one place. Commands with `make` have a `docker compose`
equivalent in the table above.

| Task | How |
|---|---|
| **Start** | `docker compose up -d` (images already built) or `make up` (builds first). Check with `docker compose ps`: all services "healthy", `minio-init` exited with 0. |
| **Stop** | `docker compose stop` (keeps the containers) or `make down` (removes them). The data stays in the volumes `minio-data` and `mongo-data`. |
| **Reset** | `make reset` deletes both volumes: **all raw, curated and MongoDB data is lost**. Then start again with the quick start above. |
| **Test** | Two suites, each in its own container: `make test` (pipeline container: ingestion, Spark, MongoDB, end-to-end, Explorer logic; **184 passed, 1 skipped** on 2026-12-04, about 5 min; the skipped test is the page test that needs Streamlit) and `make test-dashboard` (dashboard container: Explorer logic + every page with data, empty database and MongoDB down, Project scope page; **54 passed**). Stack up for both. Details: [tests/README.md](tests/README.md), [docs/test_evidence.md](docs/test_evidence.md). |
| **Schedule** | The `scheduler` service runs `PIPELINE_STEPS` (default `collect,process,load,aggregate`) once a day at `PIPELINE_RUN_AT` (UTC, default 02:00). See it with `docker compose logs -f scheduler`. To run the same batch now: `make pipeline` (do not start it while the scheduler is running: there is no lock). |
| **Check a run** | Every step writes a run log to MinIO `state/run_logs/<step>/<run_id>.json` (status, times, HTTP statuses, retries, objects, row counts, next high-water mark); loads are in MongoDB `load_runs`; the dashboard "Data quality" page shows the latest quality report, the load history and the raw files with their manifest values. |
| **Recover after a failed run** | Fix the cause (see Troubleshooting), then `make pipeline`. If new raw data arrived but a heavy step failed, `state/pipeline_pending.json` makes the next run process it even when the file is unchanged. The last good curated layer and MongoDB data stay in place: the quality gate never overwrites `curated/`, and the `agg_*` collections are swapped in only when complete. `make pipeline FORCE=1` re-runs process, load and aggregate on the current raw layer. |
| **Raw manifest for an old snapshot** | `docker compose exec -T pipeline python -m ingestion.historical_load --backfill-manifest` adds `complaints.csv.gz` and `manifest.json` to the newest snapshot if they are missing (used once on 2026-12-03 for the 2026-11-28 file). |
| **Rebuild only the dashboard collections** | `docker compose exec -T pipeline python -m database.aggregates` (about 1–3 min). |
| **Re-run the analysis** | `make notebook` (about 3–4 min), then commit `analytics/analysis.ipynb` with its outputs. |

## Dashboard pages

| Page | What it shows | Reads |
|---|---|---|
| Home | Scope, data last updated, headline numbers, one finding per section, limitations | `agg_overview`, `agg_issue`, `agg_sub_issue`, `agg_state`, `agg_response`, `agg_timely`, `agg_yearly`, `agg_channel`, `agg_lag`, `quality_reports`, `load_runs` |
| Explorer | **Filters**: month range (default = analysis window) + state, issue, type of debt, submission channel. Tiles, trend by month, issue mix, states, channel mix, response categories, all recomputed for the filter | `agg_cube_monthly` (Spark's monthly cube) |
| Sub-issues (Q1–Q3) | Issue and sub-issue shares, monthly trend of the top 5, issue mix by type of debt | `agg_issue`, `agg_sub_issue`, `agg_sub_issue_monthly`, `agg_issue_by_sub_product` |
| States (Q4–Q5) | Complaints per state and per 100,000 residents, issue mix vs national | `agg_state`, `agg_state_issue_mix` |
| Responses (Q6–Q8) | How complaints are closed, relief rate, timely rate, relief by issue | `agg_response`, `agg_timely`, `agg_response_by_issue` |
| Data quality | Rows through the layers, quality gate, quarantine reasons, empty values, load history, raw files + manifest | `quality_reports`, `load_runs`, `raw_manifest` |
| Project scope (brief) | What the course brief required, what is done differently or not done, what the team added; filters by group and status | `dashboard/brief_coverage.json` (no database) |
| Volume, channel & lag (CM1–CM3) | Complaints per month and year with the change, submission channel and its change by year, processing lag | `agg_monthly`, `agg_yearly`, `agg_channel`, `agg_channel_yearly`, `agg_lag`, `agg_lag_monthly` |

Every page handles an empty database and a stopped MongoDB with a message instead of an
error (the Project scope page needs no database at all), and never shows single complaint records.

## Where each question is answered

Questions are defined in [docs/questions.md](docs/questions.md). Query functions are in
`database/queries.py`; the aggregate collections are built by `database/aggregates.py`.

| Question | Query function | Aggregate collection | Dashboard page | Notebook section |
|---|---|---|---|---|
| Q1 issue / sub-issue shares | `top_sub_issues` | `agg_issue`, `agg_sub_issue` | Sub-issues (Q1–Q3) | 2 · Q1 |
| Q2 monthly trend, top 5 sub-issues | `sub_issue_trend` (uses `top_sub_issue_names`) | `agg_sub_issue_monthly` | Sub-issues (Q1–Q3) | 2 · Q2 |
| Q3 issue mix by type of debt | `issue_mix_by_sub_product` | `agg_issue_by_sub_product` | Sub-issues (Q1–Q3) | 2 · Q3 |
| Q4 complaints per state, per 100,000 | `complaints_by_state` | `agg_state` | States (Q4–Q5) | 3 · Q4 |
| Q5 state issue mix vs national | `issue_mix_vs_national` | `agg_state_issue_mix` | States (Q4–Q5) | 3 · Q5 |
| Q6 how complaints are closed | `response_categories`, `responses_by_state` | `agg_response` | Responses (Q6–Q8) | 4 · Q6 |
| Q7 timely response rate | `timely_rate` (`by=None` / `"state"` / `"month"`) | `agg_timely` | Responses (Q6–Q8) | 4 · Q7 |
| Q8 responses by issue | `response_by_issue` | `agg_response_by_issue` | Responses (Q6–Q8) | 4 · Q8 |
| CM1 complaints per month / year, month-on-month and year-on-year change | `monthly_volume`, `yearly_volume` | `agg_monthly`, `agg_yearly` | Volume, channel & lag | 5 · CM1 |
| CM2 submission channel, overall and by year | `complaints_by_channel`, `channel_trend` | `agg_channel`, `agg_channel_yearly` | Volume, channel & lag | 5 · CM2 |
| CM3 processing lag (received → sent to the company) | `processing_lag`, `processing_lag_trend` | `agg_lag`, `agg_lag_monthly` | Volume, channel & lag | 5 · CM3 |
| Filters: date range + state, issue, type of debt, channel | – (Spark builds the cube) | `agg_cube_monthly` | Explorer | 5 · cross-check |

Headline numbers: `overview` → `agg_overview` → dashboard Home and notebook section 1.
Data quality: `quality_reports`, `load_runs`, `raw_manifest` → dashboard "Data quality" page
and notebook section 6. Both cross-checks (sections 5 and 6) compare the notebook's numbers
with the `agg_*` collections the dashboard reads.

## Troubleshooting

| Problem | What to do |
|---|---|
| **Build fails on a slow network** (pip or Maven download timeout) | Run `docker compose build` (or `make up`) again. pip downloads and the two Spark JARs are kept in BuildKit cache mounts, so the next try continues with what was already downloaded. pip already retries 10 times with a 120 s timeout. |
| **Port already in use** (`bind: address already in use`) | Change the host port in `.env`: `DASHBOARD_PORT=8502`, `MONGO_HOST_PORT=27018` (e.g. a local MongoDB), `MINIO_API_PORT`, `MINIO_CONSOLE_PORT`. Then `docker compose up -d`. Containers still talk to each other on the default ports. |
| **`mongodb` is "unhealthy" / `pipeline` and `dashboard` do not start** | They wait for the MongoDB healthcheck. `mongosh` can take more than 10 s to start on a busy laptop, so the check has a 30 s timeout and a 60 s start period. Wait a minute, check `docker compose logs mongodb`, then run `docker compose up -d` again. |
| **Dashboard says "MongoDB is not reachable"** | `docker compose start mongodb`, wait, click **Re-check connection**. |
| **Dashboard says "No ... yet"** | The aggregate collections are missing: `docker compose exec -T pipeline python -m database.aggregates`. |
| **API collector: `BLOCKED: API returned HTTP 403`** (exit code 3) | Expected on our network: the CFPB API refuses automated clients. The scheduler uses the **three acquisition routes in order**: (1) API → (2) the official daily bulk file URL (`CFPB_ZIP_URL`; on our network HEAD is refused but GET works) → (3) the **local inbox**: download `complaints.csv.zip` in a browser and save it as `data/complaints.csv.zip` (`CFPB_LOCAL_ZIP`); the next run picks it up. See [ingestion/README.md](ingestion/README.md). |
| **`collect` fails with "No high-water mark yet"** | The raw layer is empty. Run the historical load first (`make ingest`), or `make collect SINCE=YYYY-MM-DD`. |
| **`make pipeline` says "skipped: no new data"** | Nothing new arrived since the last snapshot, and no earlier run left new data unprocessed (`state/pipeline_pending.json`). `make pipeline FORCE=1` runs the heavy steps anyway. |
| **Spark job: "QUALITY GATE FAILED"** (exit code 4, scheduler: `quality_gate_failed`) | More than 5% of rows were quarantined. The curated layer was **not** overwritten. Read the report in MinIO `quality/run_id=<id>.json` or on the dashboard "Data quality" page. |
| **Disk full during Spark or a build** | Free space (at least 15 GB), restart Docker Desktop, optionally `docker builder prune`. Old raw snapshots are deleted automatically (`RAW_SNAPSHOT_KEEP`, default 2), and so are old unzipped copies in `/tmp/cfpb_stage` (`SPARK_STAGE_DIR`) at the next Spark run. |
| **`make test-dashboard`: `pytest: not found`** | The dashboard image was built before `pytest` was added to `requirements-dashboard.txt`. Rebuild it (`docker compose build dashboard`, then `docker compose up -d dashboard`), or, if the network is too slow for a rebuild, install it in the running container: `docker compose exec dashboard pip install pytest==9.1.1` (lost when the container is recreated). |
| **A change to `dashboard/common.py` does not show** | Pages reload live, the shared module does not: `docker compose restart dashboard`. |

## Development sample

`tests/sample/sample.csv` holds 5,000 Debt collection rows for tests and development. It is
the **only** CSV allowed in git; the full dataset must never be committed (`data/`, `*.zip`
and `*.csv` are git-ignored).

The sample holds **real CFPB data**: the first 5,000 Debt collection rows of the bulk file
downloaded on 2026-11-21 (received 2023-06-23 to 2026-11-20). It is the newest complaints
only, so use it to build and test, not for analytical conclusions; those come from the full
curated dataset. Rebuild it with `make sample ZIP=data/complaints.csv.zip` (ZIP downloaded in
a browser) or `make sample` (streams from CFPB). Offline fallback:
`ingestion/make_synthetic_sample.py` (fictitious companies).

## Repository layout

| Path | Content |
|---|---|
| [`ingestion/`](ingestion/) | Historical load / daily snapshot, API collector, scheduler, MinIO and run-log helpers, sample builders |
| [`processing/`](processing/) | Spark schema, transformations (incl. derived `year_month`, `processing_lag_days` and the monthly cube), validation rules, quality report, the Spark job |
| [`database/`](database/) | MongoDB client, loader + indexes + validator, query functions (Q1–Q8, CM1–CM3), aggregate builders, population reference file, index evidence script |
| [`dashboard/`](dashboard/) | Streamlit app (home + 7 pages: Explorer, Sub-issues, States, Responses, Data quality, Volume, channel & lag, Project scope), shared helpers, the Explorer's filter logic, Dockerfile |
| [`analytics/`](analytics/) | Analysis notebook (committed with its outputs) |
| [`tests/`](tests/) | Two test suites (pipeline container, dashboard container): unit, integration, end-to-end, smoke and dashboard page tests, fakes, the dev sample |
| [`config/`](config/) | `.env.example`, MinIO init script |
| [`docs/`](docs/) | Architecture, questions, metrics, data dictionary, performance, test evidence, demo script, slides, study guide, work plans and contribution logs |
| `data/` | Local files, git-ignored (local inbox ZIP, logs) |
| `docker-compose.yml` | The 6 services and 2 volumes (`minio-data`, `mongo-data`) |
| `Dockerfile` | Pipeline image (also used by `scheduler`) |
| `Makefile` | Developer commands (table above) |
| `requirements-pipeline.txt`, `requirements-notebook.txt`, `requirements-dashboard.txt` | Pinned Python packages per image |

## Known limitations

- The CFPB API refuses our client (HTTP 403), so in practice new data comes from the daily
  bulk file (~370 MB per new file). If the file host starts refusing GET too, getting a new
  file becomes a manual step (local inbox).
- Spark recomputes the whole curated layer on every run (simple and idempotent, but ~12 min).
- The MongoDB loader deletes complaints that disappeared from the curated layer (CFPB
  removes a few from its newer files), but only after a complete curated load and only up
  to `LOAD_MAX_DELETE_SHARE` (default 1%) of the collection. A larger delete is refused
  (nothing deleted, load fails) and needs a person to check the curated layer first.
- `curated/` and `aggregates/monthly_cube/` are overwritten in place (not an atomic swap):
  a Spark crash during the final write can leave them incomplete until the next good run.
- No lock between the `scheduler` container and a manual `make pipeline`: do not start one
  while the other is running.
- The latest two months are left out of every analysis because they are incomplete
  (`docs/metrics.md` R3).

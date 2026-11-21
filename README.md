# Public Banking Complaints Data Platform

University project – **Big Data Frameworks (020IABDM2)**.
**Option 4 – Debt collection:** a batch data platform built on the
[CFPB Consumer Complaint Database](https://www.consumerfinance.gov/data-research/consumer-complaints/),
limited to complaints where `Product = "Debt collection"`.

> **Status:** project skeleton and infrastructure only. Every service runs and is tested;
> the pipeline steps are placeholders (see [Roadmap](#roadmap)).

## Scope (Option 4)

| | |
|---|---|
| **Data** | CFPB complaints, `Product = "Debt collection"` |
| **Sources** | Full history: [complaints.csv.zip](https://files.consumerfinance.gov/ccdb/complaints.csv.zip) · Incremental: [CCDB API](https://cfpb.github.io/api/ccdb/api.html) · [Field reference](https://cfpb.github.io/api/ccdb/fields.html) |
| **Analytical focus** | 1. Sub-issue breakdown · 2. Regional (state) variation · 3. Company response categories |
| **Processing style** | Batch + scheduled incremental ingestion. **No** streaming, ML or NLP |

Questions: [docs/questions.md](docs/questions.md) · Metrics: [docs/metrics.md](docs/metrics.md) ·
Fields: [docs/data_dictionary.md](docs/data_dictionary.md)

> **Limitations.** Published complaints only; counts do not measure company quality,
> market share or the true prevalence of problems.

## Architecture

```mermaid
flowchart LR
    ZIP[CFPB bulk CSV ZIP] --> COL
    API[CFPB API] --> COL
    subgraph pipeline[pipeline container]
        COL[Python collector<br/>historical + scheduled incremental]
        SPK[PySpark local mode<br/>clean, validate, dedupe]
        LOAD[Mongo loader]
    end
    COL -->|raw/| MINIO[(MinIO<br/>bucket cfpb)]
    MINIO -->|raw/| SPK
    SPK -->|curated/ quarantine/ quality/| MINIO
    MINIO -->|curated/| LOAD
    LOAD --> MONGO[(MongoDB 7<br/>serving)]
    MONGO --> DASH[Streamlit dashboard]
    MONGO --> NB[Analysis notebook]
```

Python collector → **MinIO** (raw layer) → **PySpark** (curated layer + quality) →
**MongoDB** (serving) → **Streamlit** (dashboard). Everything runs with Docker Compose.
Details: [docs/architecture.md](docs/architecture.md).

MinIO bucket `cfpb` layout: `raw/` · `curated/` · `quarantine/` · `quality/` · `state/` (high-water marks, run logs).

## Team

| Member | Roles | Responsibilities |
|---|---|---|
| **Malak** | Data acquisition lead + Data engineering lead | Historical download, API collector, scheduling, run logs, MinIO raw layer, Spark job, deduplication, data quality, quarantine |
| **Zahraa** | Database lead + Analytics lead + Visualisation and delivery lead | MongoDB schema, loading, indexes, queries, analysis notebook, Streamlit dashboard, README and documentation |
| **Both** | | Integration, testing, demonstration |

## Prerequisites

- **Docker Desktop** (or Docker Engine) with **Compose v2** (`docker compose version`). Allow ~4 GB RAM for Docker.
- **GNU make**: preinstalled on macOS/Linux. On Windows: `winget install ezwinports.make`,
  or use WSL, or run the `docker compose` commands shown in the table below directly.
- **git**. No local Python or Java needed: everything runs in containers.
- Free ports: 9000, 9001, 27017, 8501 (all configurable in `.env`).

## Setup from a fresh clone

```bash
git clone <repo-url> && cd <repo-folder>
cp config/.env.example .env     # then edit .env: set your own users/passwords
make up                         # build images, start all services (first build: several minutes)
make test                       # run the smoke tests in the pipeline container
```

Then open the dashboard at <http://localhost:8501>. It should show **🟢 MongoDB connected**.

> If port 27017 is already used by a MongoDB installed on your machine, set
> `MONGO_HOST_PORT=27018` in `.env`. Containers still talk to each other on 27017.

## Services and URLs

| Service | URL / port (host) | Purpose | Health check |
|---|---|---|---|
| `minio` | API <http://localhost:9000> · Console <http://localhost:9001> | Object storage (raw/curated/…) | `/minio/health/live` |
| `minio-init` | – (runs once, then exits) | Creates bucket `cfpb` + prefixes | exits with code 0 |
| `mongodb` | `localhost:27017` (`MONGO_HOST_PORT`) | Serving database | `mongosh ping` |
| `pipeline` | – (`make shell`) | Python 3.11 + Java 17 + PySpark 3.5.9: ingestion, Spark, tests | imports + `java -version` |
| `dashboard` | <http://localhost:8501> | Streamlit dashboard | `/_stcore/health` |

Log in to the MinIO console with `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` from `.env`.
MongoDB from the host (e.g. Compass): `mongodb://<user>:<password>@localhost:27017/?authSource=admin`.

## Make commands

| Command | What it does | Without make |
|---|---|---|
| `make up` | Build images and start all services in the background | `docker compose up -d --build` |
| `make down` | Stop and remove containers. **Data volumes are kept** | `docker compose down` |
| `make reset` | Stop everything **and delete the MinIO + MongoDB volumes** (all data lost) | `docker compose down -v --remove-orphans` |
| `make logs` | Follow the logs of all services (Ctrl+C to stop) | `docker compose logs -f --tail=100` |
| `make ps` | Show service status and health | `docker compose ps` |
| `make test` | Run the test suite in the pipeline container | `docker compose exec -T pipeline pytest -v tests` |
| `make sample` | Rebuild `tests/sample/sample.csv` (first 5,000 Debt collection rows) from the CFPB ZIP URL. Use `make sample ZIP=data/complaints.csv.zip` for a local copy | `docker compose exec -T pipeline python ingestion/make_sample.py` |
| `make shell` | Open a bash shell in the pipeline container | `docker compose exec pipeline bash` |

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

## Folder guide

| Folder | Purpose | Owner |
|---|---|---|
| [`ingestion/`](ingestion/) | Historical download, API collector, MinIO helper, sample builders | Malak |
| [`processing/`](processing/) | Spark schema and job: raw → curated, quality, quarantine | Malak |
| [`database/`](database/) | MongoDB client, loader, indexes, queries | Zahraa |
| [`analytics/`](analytics/) | Analysis notebook | Zahraa |
| [`dashboard/`](dashboard/) | Streamlit app and its Dockerfile | Zahraa |
| [`tests/`](tests/) | Smoke tests (later: pipeline tests) and the dev sample | Both |
| [`config/`](config/) | `.env.example`, MinIO init script | Both |
| [`docs/`](docs/) | Architecture, questions, metrics, data dictionary, contribution logs | Zahraa (+ both logs) |

Root files: `docker-compose.yml`, `Dockerfile` (pipeline image), `Makefile`,
`requirements-pipeline.txt`, `requirements-dashboard.txt` (all versions pinned).

## Roadmap

- [x] **Setup**: repository structure, Docker Compose, MinIO/MongoDB helpers, smoke tests, dev sample
- [ ] **Historical ingestion**: full ZIP → `raw/historical/`, run log, initial high-water mark (Malak)
- [ ] **API collector + scheduling**: incremental pulls → `raw/api/`, high-water mark, retries, schedule (Malak)
- [ ] **Spark processing + quality**: filter, clean, validate, dedupe → `curated/`, `quarantine/`, `quality/` (Malak)
- [ ] **MongoDB loading + indexes**: upserts, aggregate collections, indexes (Zahraa)
- [ ] **Analysis**: notebook answering the Option 4 questions (Zahraa)
- [ ] **Dashboard**: sub-issue, state and company-response views with filters (Zahraa)
- [ ] **Tests**: unit tests for validation, dedupe, loaders; end-to-end test on the sample (Both)
- [ ] **Full run**: complete historical + incremental run on the real dataset (Both)
- [ ] **Report and demo** (Both)

# config/

**Purpose:** configuration template and the MinIO init script.

| File | What it is |
|---|---|
| `.env.example` | Template for all credentials and settings. Copy to the repo root: `cp config/.env.example .env`, then edit. **Never commit `.env`.** |
| `minio-init.sh` | Run by the one-shot `minio-init` service: creates bucket `cfpb` with prefixes `raw/ curated/ quarantine/ quality/ state/` (an empty `.keep` object in each; idempotent) |

Settings in `.env.example`, by group:

| Group | Variables |
|---|---|
| MinIO | `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` (min. 8 characters), `MINIO_BUCKET`, `MINIO_ENDPOINT`, `MINIO_SECURE`, host ports `MINIO_API_PORT`, `MINIO_CONSOLE_PORT` |
| MongoDB | `MONGO_INITDB_ROOT_USERNAME`, `MONGO_INITDB_ROOT_PASSWORD`, `MONGO_HOST`, `MONGO_PORT`, `MONGO_DB`, host port `MONGO_HOST_PORT` |
| MongoDB loader | `LOAD_MAX_DELETE_SHARE` (default 0.01: the sync may delete at most 1% of `complaints` in one load, otherwise it deletes nothing and fails) |
| Dashboard | `DASHBOARD_PORT` (host port, default 8501) |
| CFPB source | `CFPB_ZIP_URL`, `CFPB_API_URL`, `CFPB_PRODUCT`, `CFPB_API_OVERLAP_DAYS` (default 3), `CFPB_DOWNLOAD_ATTEMPTS` (5), `RAW_SNAPSHOT_KEEP` (2), `CFPB_LOCAL_ZIP` (local inbox, default `data/complaints.csv.zip`) |
| Scheduler | `PIPELINE_RUN_AT` (UTC `HH:MM`, default 02:00), `PIPELINE_STEPS` (default `collect,process,load,aggregate`), `PIPELINE_SNAPSHOT_FALLBACK` (`true`) |
| Spark | `SPARK_DRIVER_MEMORY` (default 2g) |

`MINIO_ENDPOINT`, `MONGO_HOST` and `MONGO_PORT` are set again in `docker-compose.yml` for the
containers, so the values inside the Docker network are always `minio:9000` and
`mongodb:27017`. Change only the host ports if a port is already used on your machine.

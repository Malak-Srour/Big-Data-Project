# Demo script (10 minutes)

A live demo of the whole platform, step by step. Commands are run from the repository root
in a terminal (Git Bash, macOS/Linux shell or WSL). Without GNU make, use the
`docker compose ...` command given next to each `make` command.

The example numbers below come from the full run of 2026-12-03 (CFPB file of 2026-11-28).
After a new run they can be a little different: always read them from the screen.

Slides: [`docs/demo.html`](demo.html) (open it in a browser; arrow keys or Space to step, `F` = full screen, `P` = present mode). The spoken 10-minute talk for two speakers is in [`presentation_script.docx`](presentation_script.docx).

## Before the demo (the same day, not live)

1. Start the stack and check that everything is healthy:
   `docker compose up -d` then `docker compose ps`.
2. Run the daily batch once: `make pipeline` (= `docker compose exec -T pipeline python -m ingestion.scheduler --once`).
   If CFPB published a new bulk file that day, this downloads it (~370 MB) and runs Spark,
   the load and the aggregates (~35 min). Doing it **before** the demo means that the live
   `make pipeline` in step 5 finds "nothing new" and finishes in seconds.
3. Run the tests once: `make test` (= `docker compose exec -T pipeline pytest -v tests`; 180
   passed, 1 skipped, about 5 min) and `make test-dashboard` (51 passed).
4. Open these tabs: dashboard <http://localhost:8501> (8501 by default; 8502 if `DASHBOARD_PORT=8502`
   is set in `.env`, as on the team laptop), MinIO console <http://localhost:9001>
   (log in with `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` from `.env`), and
   `analytics/analysis.ipynb` (on GitHub or in VS Code; it is saved with its outputs).
5. Make sure no scheduled run starts during the demo (`PIPELINE_RUN_AT`, default 02:00 UTC).

## The demo

### 1. The stack (1 min)

```bash
docker compose ps
```

**Say:** "Everything runs on one laptop with Docker Compose: MinIO is our object storage,
MongoDB the serving database, `pipeline` has Python, Java 17 and PySpark in local mode,
`scheduler` runs the daily batch, and the Streamlit dashboard reads MongoDB. `minio-init`
created the bucket and exited. All services have health checks."

### 2. The layers in MinIO (1.5 min)

In the MinIO console, open bucket `cfpb` and show:

- `raw/historical/ingest_date=.../complaints.csv.zip`: **"The bulk file exactly as CFPB
  published it. We keep the two newest. Each one has its SHA-256 and the HTTP headers as
  metadata, so we can tell if a new download is really new."** (Click an object → metadata.)
- `complaints.csv.gz` and `manifest.json` next to it: **"The extracted CSV, gzip-compressed
  (5.9 GB as plain text), and the manifest: source, download time, sizes, checksums and
  record counts: 19,514,116 rows, 1,248,220 of them debt collection."**
- `curated/complaints/year=.../month=.../`: **"Clean, typed Parquet, one row per complaint,
  partitioned by year and month, with derived fields such as `year_month` and the processing
  lag."**
- `aggregates/monthly_cube/`: **"Spark also sums the complaints per month, state, issue, type
  of debt and channel: 206,708 rows. The dashboard filters use it."**
- `quarantine/run_id=.../`: **"Rows that failed a validation rule, with the reason. We never
  silently drop data."**
- `state/high_water_mark.json` and `state/run_logs/`: **"The newest complaint date we have,
  and one log per run of every step, also when it failed."**

### 3. The quality report (1 min)

```bash
docker compose exec -T pipeline python -c "from ingestion.common import minio_client as m; c=m.get_client(); n=sorted(x for x in m.list_objects(c, prefix='quality/') if x.endswith('.json'))[-1]; print(n); print(m.download_bytes(c, n).decode())"
```

**Say:** "Spark wrote this report: 1,248,220 debt collection rows in, 1,908 quarantined, that
is 0.15%; most of them have a 'date sent to company' before the 'date received'. The quality
gate is 5%: above that, the job fails and the curated layer is not overwritten. The report
also checks that the monthly cube adds up to the curated rows."

### 4. MongoDB (1 min)

```bash
docker compose exec -T pipeline python -c "from database.mongo_client import get_database; db=get_database(); [print(f'{n:28} {db[n].estimated_document_count():>10,}') for n in sorted(db.list_collection_names())]"
```

**Say:** "`complaints` has 1,246,312 documents, exactly the curated rows. `_id` is the
complaint id, so loading twice never creates duplicates, and complaints that CFPB removes
from its file are deleted by the loader (at most 1% per load, a safety limit). The `agg_*`
collections are what the dashboard reads: small per-question collections built by MongoDB
aggregation, and `agg_cube_monthly`, the Spark cube, for the filters. `load_runs` records every load,
`quality_reports` is a copy of the Spark reports, `raw_manifest` lists the raw files."

### 5. `make pipeline`: the daily run (1.5 min)

```bash
make pipeline
# without make: docker compose exec -T pipeline python -m ingestion.scheduler --once
```

Expected output (each step prints its output when it ends):

1. `collect` → `BLOCKED: API returned HTTP 403 ...`
2. `[scheduler] collect blocked by the API -> fallback to the daily bulk snapshot`
3. `snapshot` → `Server file unchanged since ... (GET headers) -> body not downloaded`,
   `result=unchanged`
4. `process skipped: no new data ...`, the same for `load` and `aggregate`

**Say:** "The CFPB API refuses automated clients from our network with HTTP 403. We never
disguise our client. The scheduler then uses route 2, the official daily bulk file. The host
refuses HEAD but accepts GET, so we send a conditional GET and compare the ETag and
Last-Modified with the file we already have, before downloading the body. Nothing new today,
so the three heavy steps, about 35–40 minutes of CPU, are skipped. If the file URL is blocked
too, route 3 is a local inbox: a file downloaded by hand into `data/`."

If the output shows a new download instead, see "If something fails" below.

### 6. The dashboard (2.5 min)

Open <http://localhost:8501> (or the port set in `DASHBOARD_PORT`, e.g. <http://localhost:8502>).

- **Home:** "1,063,945 complaints in the analysis window May 2017 – September 2026. The
  window ends two months before the newest complaint because recent months are incomplete.
  The 'data last updated' line shows the load time, the aggregates build time and the newest
  complaint date."
- **Explorer:** pick a state (e.g. TX) and a type of debt. "Date range plus four filters:
  state, issue, type of debt, channel. Tiles and charts are recomputed from the Spark cube.
  An empty result or a reversed date range gives a message, not an error."
- **Sub-issues (Q1–Q3):** "'Attempts to collect debt not owed' is 46% of complaints; the
  largest sub-issue is 'Debt is not yours', 26% of complaints with a sub-issue."
- **States (Q4–Q5):** "We compare states per 100,000 residents, not raw counts. Georgia has
  the highest rate (about 786 per 100,000), Vermont the lowest (about 56)."
- **Responses (Q6–Q8):** "About 21% of final responses report relief, almost all
  non-monetary; monetary relief is only 0.34%. 96.9% of complaints get a timely response."
- **Data quality:** "Rows through each layer, the gate, the quarantine reasons, the load
  history, and the list of raw files with their manifest values."
- **Volume, channel & lag:** "Complaints grew strongly: 155,845 in 2024 (+128.8% on 2023) and
  283,180 in 2025 (+81.7%). This can reflect use of the CFPB portal, not only more problems.
  96.7% of complaints come through the web. The median processing lag is 0 days: 88.5% are
  sent to the company the same day. That is the CFPB's routing time, not the company's
  resolution time."

- **Project scope:** "What the brief required, what we did differently and what we added.
  Most requirements are done; the honest list is at the top: the API is blocked, so updates
  come from the official daily file, and the technical report and reflections are still to
  write."

**Say for every page:** "Each chart states its date range and denominator, small groups
(fewer than 100 complaints) are marked, and the limitations note is always there: these are
published complaints, not a measure of company quality."

### 7. The notebook (1 min)

Show `analytics/analysis.ipynb` (already executed).

**Say:** "The notebook answers Q1–Q8 and the common measures CM1–CM3 with tables, charts and
a written finding each. It calls the same functions in `database/queries.py` as the
aggregates, so the dashboard and the notebook cannot disagree. Sections 5 and 6 cross-check
the numbers with the dashboard collections, including the Spark cube. `make notebook`
re-runs it in about 4 minutes."

### 8. Tests (0.5 min)

```bash
docker compose exec -T pipeline pytest -q tests/test_ingestion_api.py tests/test_ingestion_historical.py tests/test_ingestion_scheduler.py
```

**Say:** "These run in seconds with a fake MinIO and a fake HTTP server: the 403 fallback,
resume of broken downloads, 'nothing new' detection, retention. `make test` also runs the
Spark, MongoDB and end-to-end tests, on separate test databases and a separate bucket: 180
pass. One end-to-end test feeds 10% bad rows and checks that the quality gate stops the job.
`make test-dashboard` runs every page with data, with an empty database and with MongoDB
down: 51 pass."

## If something fails during the demo

| Problem | What to do |
|---|---|
| `make: command not found` | Use the `docker compose exec ...` command shown next to it. |
| A service is not `healthy` | `docker compose ps`, then `docker compose logs <service> --tail=50`. MongoDB can need up to a minute after a start; run `docker compose up -d` again. |
| Dashboard does not open | Check the port: `DASHBOARD_PORT` in `.env` (default 8501). `docker compose restart dashboard`, wait 20 s. |
| Dashboard says "MongoDB is not reachable" | `docker compose start mongodb`, wait, click **Re-check connection**. |
| A page says "No ... yet" | Aggregates missing: `docker compose exec -T pipeline python -m database.aggregates` (~1–3 min). Meanwhile show the notebook. |
| The Explorer takes several seconds to open | Normal on the first visit: it loads the 206,708 cube rows once (about 8 s), then each filter change takes about 1 s. Open it once before the demo. |
| `make pipeline` starts downloading a new file | CFPB published a new file since the last run. Do not press Ctrl+C. Let it run (~35 min) and continue with the dashboard: it keeps showing the previous aggregates, because new ones are swapped in only when they are complete. Explain that this is the "new data" path. |
| `make pipeline` ends "FAILED" (no network) | Explain the three routes; show the run log in MinIO `state/run_logs/scheduler/`. The data already loaded is not affected. |
| MinIO console login fails | Use the values of `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` in `.env`, not the template. |
| Laptop very slow | Show the notebook outputs and the dashboard only; skip the live commands. |

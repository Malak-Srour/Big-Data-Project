# ingestion/

**Purpose:** get CFPB complaint data into the MinIO **raw layer**, unchanged, with run logs, and run the daily batch.

| File | Status | What it does |
|---|---|---|
| `common/minio_client.py` | ✅ working | MinIO helper: connect, create bucket, upload (file/bytes), download, list, remove |
| `common/state.py` | ✅ working | Run ids, run logs and the high-water mark in `cfpb/state/` |
| `make_sample.py` | ✅ working | Streams the full CFPB ZIP (or a local ZIP/CSV) and writes the first 5,000 `Debt collection` rows to `tests/sample/sample.csv` |
| `make_synthetic_sample.py` | ✅ working | Offline fallback: deterministic **synthetic** sample with the exact CFPB columns (fictitious companies) |
| `historical_load.py` | ✅ working | Full `complaints.csv.zip` (batch load, and the daily `snapshot` step) into `cfpb/raw/historical/` |
| `api_collector.py` | ✅ working | Incremental pulls from the CFPB search API into `cfpb/raw/api/`, driven by the high-water mark |
| `scheduler.py` | ✅ working | Daily batch: collect (or snapshot) -> process -> load -> aggregate |

## Batch + scheduled incremental ingestion

* **Batch:** `make ingest` lands the full history (`historical_load.py`).
* **Scheduled incremental:** the `scheduler` service runs the pipeline every day at `PIPELINE_RUN_AT` (UTC).
  The new data is looked for along **three routes, in this order**:
  1. **API** (`collect`): the CFPB search API, for the days after the high-water mark.
  2. **Bulk file URL** (`snapshot`, only if the API is blocked and `PIPELINE_SNAPSHOT_FALLBACK=true`):
     CFPB's official daily `complaints.csv.zip` (the whole database, republished every day).
     Same data as the API, but a much larger download. The Spark job recomputes from the
     newest snapshot and deduplicates on `complaint_id`, so a newer snapshot is a correct update.
  3. **Local inbox** (inside `snapshot`, only if the URL is blocked or fails): a copy of
     `complaints.csv.zip` downloaded by hand in a browser to `CFPB_LOCAL_ZIP`
     (default `data/complaints.csv.zip`). It is loaded exactly like `make ingest ZIP=...`.
     The run log records `source_used` (`url` / `local_inbox`), `url_blocked` and the
     file's modification time (`inbox_modified_at`).

**Honest status on our network** (measured 2026-11-28, honest User-Agent
`cfpb-debt-collection-student-project/0.1 (university coursework)`, never disguised):
* route 1, the API: **HTTP 403** for every request -> the collector ends blocked;
* route 2, the bulk file: **HEAD -> 403, GET -> 200** (about 373 MB, with `ETag`, `Last-Modified`,
  `Accept-Ranges`). So the daily run works fully automatically through route 2. Because HEAD is
  refused, the "nothing new" check is done on the headers of a conditional GET, before any of the
  body is downloaded;
* route 3, the local inbox, is the safety net if the file host starts refusing GET too. Then the
  schedule and the incremental logic (high-water mark, change detection, skipping unchanged days,
  retention, dedupe) still run every day, but **getting a new file becomes a manual step**:
  download `complaints.csv.zip` in a browser into `data/`, and the next daily run picks it up.

How each part behaves:
* The collector ends **blocked** (exit code 3) on HTTP 403.
* `snapshot` first sends a **HEAD** request and compares `ETag` / `Last-Modified` /
  `Content-Length` with the values stored on the newest raw snapshot. If HEAD is refused, the GET
  is conditional (`If-None-Match` / `If-Modified-Since`) and its headers are compared before the
  body is read. Unchanged -> no download. Without such headers (or for the inbox file) the SHA-256
  is compared with the raw layer instead.
* When nothing new arrived, the scheduler **skips** process / load / aggregate that day
  (~40 minutes of CPU saved; `--force` / `make pipeline FORCE=1` runs them anyway). An old inbox
  file identical to the newest snapshot gives "unchanged", not an error.
* Downloads stream to disk, retry with backoff (`CFPB_DOWNLOAD_ATTEMPTS`), resume with an
  HTTP Range request after a broken connection and are checked against `Content-Length`.
* After a new upload only the newest `RAW_SNAPSHOT_KEEP` (default 2) snapshots are kept;
  older ones are deleted and listed in the run log. "Newest" = newest `ingest_date=` folder,
  then newest upload time (object last-modified), never the name alone.
* Snapshots are named by UTC day: `raw/historical/ingest_date=YYYY-MM-DD/complaints.csv.zip`.
  If a **different** file was already uploaded that day, the new one is stored next to it as
  `complaints-<first 8 hex of its SHA-256>.csv.zip`, so nothing is overwritten.
* **Extracted copy and manifest:** next to each new ZIP the snapshot step stores
  `complaints.csv.gz` (the CSV extracted from the ZIP, gzip-compressed; gunzip gives the
  extracted file byte for byte) and `manifest.json` (source URL, route used, download time,
  ZIP size + SHA-256, CSV size + SHA-256 of the uncompressed bytes, total / Debt collection /
  malformed rows, newest date received, HTTP validators, run id). The CSV is streamed out of
  the ZIP **once**: the same pass counts the rows (high-water mark), hashes the CSV and writes
  the gzip temp file, which is uploaded and deleted. The plain CSV (several GB) is never
  written. A second file of the same day gets `complaints-<sha8>.csv.gz` and
  `manifest-<sha8>.json`. Retention deletes an old snapshot together with both companions.
  For a snapshot stored before this existed: `python -m ingestion.historical_load
  --backfill-manifest` (copies the newest ZIP from MinIO to a temp folder, checks its SHA-256,
  creates both objects, cleans up; does nothing when they already exist).
* **Run logs** (`state/run_logs/<step>/<run_id>.json`, brief section 5.2): run id, start and end
  time, status and error for every run. `details` adds, for both collectors: source URL or
  endpoint, non-secret request parameters (`request` / `request_params`), the requested window
  (`requested_window`; the bulk file is always the whole database), pagination state (API:
  `pagination` = day and `frm` in progress, last completed day), HTTP statuses and retry
  counts (`http`), the final `result` (`uploaded` / `collected` / `unchanged` / `blocked` /
  `failed`), the raw object paths (`object`, `csv_gz_object`, `manifest_object`, API
  `page_objects`), record counts (`records`) and checksums (`sha256`, `csv_sha256`, SHA-256
  per API page), and `high_water_mark_for_next_run`. Blocked and failed runs keep what was
  known when they stopped.
* **Catching up after a failed day:** when `collect` or `snapshot` brings new data, the
  scheduler writes `state/pipeline_pending.json` ("raw layer ahead of the serving layer").
  It is deleted only when process, load and aggregate all succeeded in one run. While it
  exists, the heavy steps run even if the next day's file is unchanged. The scheduler run
  log notes when the flag was found, set, kept or cleared.
* Each step's output (stdout + stderr) is streamed line by line into the scheduler's output
  while the step runs, so long steps (Spark, load) never look stuck.

| collect | snapshot (URL, else local inbox) | process, load, aggregate |
|---|---|---|
| succeeded | not run | run |
| unchanged (no pages) | not run | skipped (no new data), unless `--force` |
| blocked | succeeded (new file from URL or inbox) | run |
| blocked | unchanged (same file from URL or inbox) | skipped (no new data), unless `--force` |
| blocked | blocked (URL refused, no inbox file) | not run, run failed |
| blocked | failed | not run, run failed |
| blocked, fallback off | not run | not run, run failed |
| failed | not run | not run, run failed |

"skipped (no new data)" does not apply while `state/pipeline_pending.json` exists (see above).
If `process` ends with the quality gate failed, the run stops with `quality_gate_failed`
(curated left unchanged, flag kept).

You can also run the snapshot path directly:
`python -m ingestion.scheduler --once --steps snapshot,process,load,aggregate`
(or only the step: `make snapshot`; `--no-inbox` disables route 3).

**Exit codes** (`api_collector`, `historical_load`): `0` success (prints `result=unchanged` when
nothing new), `2` failed, `3` blocked (server refused access and, for `historical_load`, no inbox file).
The scheduler reads exit `3` as "blocked" only for `collect` / `snapshot`; for the Spark job
(`process`) exit `4` means "quality gate failed". Any other non-zero exit is "failed".

Rules for this layer:
- The raw layer stores source data **exactly as received** (no filtering, no cleaning).
- Every run writes a run log to `cfpb/state/run_logs/`.
- Re-running a step must be safe (idempotent).

Run inside the pipeline container (`make shell`), e.g. `python ingestion/make_sample.py`.

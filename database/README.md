# database/

**Purpose:** the MongoDB **serving layer** – schema, loading, indexes, reusable queries and the
small pre-aggregated collections the dashboard reads.

| File | Status | What it does |
|---|---|---|
| `mongo_client.py` | ✅ working | Builds the connection from env vars; `get_client()`, `get_database()`, `ping()`, `server_info()` |
| `load_mongo.py` | ✅ working | Reads the curated Parquet from MinIO (or the dev sample, cleaned with the Spark job's rules), upserts into `complaints` (`_id` = `complaint_id`), deletes the complaints no longer in the curated layer (sync, with a safety limit), creates the indexes and the `$jsonSchema` validator, records each load in `load_runs` |
| `queries.py` | ✅ working | Analysis window (R2/R3) and one function per question Q1–Q8 (+ `overview`), shared by the notebook and the aggregates |
| `aggregates.py` | ✅ working | Rebuilds the dashboard collections: 17 `agg_*` collections (Q1–Q8, the common measures `agg_monthly`, `agg_yearly`, `agg_channel`, `agg_channel_yearly`, `agg_lag`, `agg_lag_monthly`, and `agg_cube_monthly` loaded from Spark's monthly cube), `quality_reports` (copied from MinIO `quality/`) and `raw_manifest` (list of the files under MinIO `raw/`; a snapshot's row carries the values of its `manifest.json`, its `.csv.gz` and `manifest.json` have the kinds `historical_extracted` / `historical_manifest`) |
| `index_evidence.py` | ✅ working | Explains 3 typical queries with the planner's index and with a forced collection scan; prints the table of `docs/performance.md` ("Index evidence") |
| `reference/state_population.json` | ✅ data | US Census 2020 resident population, 50 states + DC (for complaints per 100,000 residents, M6) |

```bash
docker compose exec -T pipeline python -m database.load_mongo                  # curated layer (daily batch)
docker compose exec -T pipeline python -m database.load_mongo --source sample  # dev sample
docker compose exec -T pipeline python -m database.aggregates                  # dashboard collections
docker compose exec -T pipeline python -m database.index_evidence              # index vs. collection scan
```

Collections, indexes and the validator are described in
[`docs/architecture.md`](../docs/architecture.md#serving-layer-mongodb). Which function
answers which question: [`docs/questions.md`](../docs/questions.md#where-each-question-is-answered).

Notes:

- Every aggregate is written to `<name>__tmp` first and then renamed over the old collection,
  so the dashboard never reads a half-built collection. `quality_reports` is upserted on run id.
- If MinIO is down, the `quality`, `raw_manifest` and `cube` builders are skipped with a
  message; the other builders still run. `cube` is also skipped while there is no
  `aggregates/monthly_cube/` in MinIO (Spark job not run since the cube was added). It reads
  the Parquet with a local Spark session started for this builder only (the pipeline image
  has no other Parquet reader), so the aggregate step takes a little longer when it runs.
- The common measures (`monthly_volume`, `yearly_volume`, `complaints_by_channel`,
  `channel_trend`, `processing_lag`, `processing_lag_trend`; metrics.md M11–M15) compute the
  month and the lag from the dates when a complaint was loaded before `year_month` /
  `processing_lag_days` existed.
- `raw_manifest` exists only after `database.aggregates` has run once with this version of the
  code.
- **Sync.** Every load writes its run id into `_meta.load_run_id` of each complaint. After a
  complete load from the curated layer (nothing rejected, every row written) the loader
  deletes the complaints with another run id: CFPB removed them from its newer file. The
  counts are stored in `load_runs` (`stale_found`, `deleted`) and printed.
- **Safety limit.** If those complaints are more than `LOAD_MAX_DELETE_SHARE` of the
  collection (default `0.01` = 1%), nothing is deleted, the run gets status `partial` with a
  `message`, and the command exits 1 (the scheduler then stops before the aggregates). A
  broken or partial read can therefore never wipe the database. Check the curated layer,
  then re-run (or raise the limit in `.env` for one run if the change is real).
- No sync for `--source sample` or when anything was rejected.
- No index on `_meta.load_run_id`: every load rewrites that field in every document, so the
  index would slow every upsert to speed up one query per load. The sync scans the
  collection once instead (about 3 s warm, ~36 s cold on 1.25M documents).

Connection settings: `MONGO_HOST`, `MONGO_PORT`, `MONGO_DB`, `MONGO_INITDB_ROOT_USERNAME`,
`MONGO_INITDB_ROOT_PASSWORD` (from `.env`). From your own machine, MongoDB is on
`localhost:${MONGO_HOST_PORT}` (default 27017).

# Performance

All numbers were **measured on one laptop, Docker Desktop, Spark in local mode**
(`local[*]`, `SPARK_DRIVER_MEMORY=2g`), on the real CFPB bulk files of November 2026. They
are single runs, not averages, and they change with the machine and with what else is
running. Treat them as orders of magnitude.

## Timings per step

Three real runs so far:

- **First load, 2026-11-22**: bulk file of 2026-11-22, everything from scratch.
- **Incremental run, 2026-11-28**: the scheduler found a new daily bulk file (the API
  answered 403, so it used the snapshot fallback) and ran every step. Times from
  `data/pipeline_run.log` and the run logs in MinIO `state/run_logs/`.
- **Full forced run, 2026-12-03**: same CFPB file as 2026-11-28 (no download). First the
  backfill of the extracted copy and the manifest, then `scheduler --once --force --steps
  process,load,aggregate` with the new derived fields, the Spark cube and the six new
  collections. Times from `data/step4_run.log` and the run logs.

| Step | Command | First load (2026-11-22) | Incremental run (2026-11-28) | Full forced run (2026-12-03) |
|---|---|---|---|---|
| Historical load / snapshot | `python -m ingestion.historical_load` | **200 s** from a local ZIP (~370 MB): SHA-256, upload to MinIO, one scan of the CSV → 1,243,359 Debt collection rows | **1,653 s**, including the download of the 373 MB file from CFPB → 1,248,220 Debt collection rows | `--backfill-manifest`: **732 s**: copy the ZIP from MinIO, extract + gzip the 5.9 GB CSV (373 MB stored), scan 19,514,116 rows, write `manifest.json` |
| Spark job | `python -m processing.spark_job` | **725 s** → 1,241,453 curated, 1,906 quarantined (**0.15%**), 0 duplicates | **1,299 s** → 1,246,312 curated, 1,908 quarantined (**0.15%**), 0 duplicates | **845 s** → 1,246,312 curated, 1,908 quarantined, 0 duplicates + monthly cube 206,708 rows |
| MongoDB load | `python -m database.load_mongo` | **1,125 s**: 1,241,453 inserted | **738 s**: 4,940 inserted, 1,241,372 updated (the loader did not delete yet: 81 complaints that CFPB removed stayed in MongoDB) | **909 s**: 0 inserted, 1,246,312 updated (new fields), 0 stale, 0 deleted |
| Aggregates | `python -m database.aggregates` | **~180 s** | ~207 s (from the log times) | **~192 s** for 19 collections incl. the 206,708-document cube (load finished 19:25:58, scheduler finished 19:29:10; ~184 s when re-run alone right after) |
| **Whole scheduler run** | `python -m ingestion.scheduler --once` | not recorded as one run | **3,957 s** (66 min) | **2,004 s** (33 min; process + load + aggregate, no download) |

Measured on 2026-11-28/29 after the run, with nothing else running:

| Step | Result | Time |
|---|---|---|
| MongoDB load with the new sync (`database.load_mongo`) | read 1,246,312, inserted 0, updated 1,246,312, rejected 0, **stale 81, deleted 81** → `complaints` = 1,246,312 = curated | **751 s** (of which the sync, one count + one delete, 18.7 s) |
| Aggregates (`database.aggregates`) | 12 collections (10 `agg_*`, `quality_reports`, `raw_manifest`) | **102 s** |
| Notebook (`jupyter execute analytics/analysis.ipynb`) | 32 code cells, no errors; its cross-check with `agg_*` matches | **230 s** |
| Notebook with section 5 (2026-12-03, three executions) | 42 code cells, no errors; both cross-checks match (incl. the Spark cube) | **177 s, 233 s, 208 s** |

The heavy steps (process + load + aggregate) take about 35–40 minutes (incremental run:
1,299 + 738 + ~207 s ≈ 37 min). This is why the
scheduler skips them on days when nothing new arrived (`docs/architecture.md`).

Notes on the numbers:

- **Spark** includes downloading the ZIP from MinIO and unzipping it to
  `/tmp/cfpb_stage/` (several GB), reading the CSV with the explicit schema, validation,
  dedupe (a window over `complaint_id`) and writing Parquet partitioned by year/month back
  to MinIO through S3A. Every run is a full recompute. The incremental run was slower
  (1,299 s vs 725 s) on almost the same amount of data; we did not find a cause in the
  logs, which shows how much these single runs vary on a laptop.
- **MongoDB load** is the slowest step: rows are streamed from Spark to Python
  (`toLocalIterator`) and written in batches of 1,000 `ReplaceOne` upserts. Every upsert
  also updates the 7 indexes on `complaints`. A second load of the same data inserts
  nothing, but it still reads and rewrites every document (`_meta.load_run_id` changes).
- **Sync** (since the loader deletes complaints that left the curated layer): it counts the
  documents whose `_meta.load_run_id` is not the current one, then deletes them. There is no
  index on that field (every load rewrites it in every document, so the index would slow
  every upsert); a collection scan for the count took **36 s cold** (data not in memory) and
  **3 s warm** on 1,246,393 documents, and the whole sync took 18.7 s in the real load.
- **Aggregates**: each builder runs aggregation pipelines over the analysis window
  (1,063,945 complaints). The `cube` builder only copies Spark's Parquet cube into
  `agg_cube_monthly` (206,708 documents, in batches, swapped in when complete).
- Quality reports: first load 1,754 rows `sent_before_received` + 152 `unknown_state`;
  incremental run 1,754 + 154. Quality gate passed both times (limit 5%).

## Why the dashboard is fast

The dashboard never queries the 1.25M-document `complaints` collection. Each page reads a
few pre-aggregated collections. Document counts on 2026-12-03 (after the full forced run):

| Collection | Documents |
|---|---|
| `agg_overview` | 1 |
| `agg_issue` | 7 |
| `agg_response_by_issue` | 7 |
| `agg_sub_issue` | 33 |
| `agg_state`, `agg_response` | 62 each |
| `agg_issue_by_sub_product` | 77 |
| `agg_timely` | 176 |
| `agg_state_issue_mix` | 404 |
| `agg_sub_issue_monthly` | 565 |
| `agg_lag` | 1 |
| `agg_channel` | 6 |
| `agg_yearly` | 10 |
| `agg_channel_yearly` | 60 |
| `agg_monthly`, `agg_lag_monthly` | 113 each |
| `agg_cube_monthly` (Explorer only) | 206,708 |

Results are also cached in the dashboard for 5 minutes (`st.cache_data(ttl=300)`); the
Explorer keeps the cube for one hour.

### New query functions and the Explorer (measured 2026-12-03)

The common measures (CM1–CM3) are computed by `database/queries.py` over the 1,063,945
complaints of the window. Times as printed by the notebook (`timed`), first and last of
three executions (the last ran while another script read the cube, so it is slower):

| Function | Collection it fills | Time |
|---|---|---|
| `monthly_volume` | `agg_monthly` | 2.7 s / 4.9 s |
| `yearly_volume` | `agg_yearly` | 2.1 s / 7.1 s |
| `complaints_by_channel` | `agg_channel` | 3.9 s / 9.9 s |
| `channel_trend` | `agg_channel_yearly` | 4.9 s / 7.0 s |
| `processing_lag` | `agg_lag` | 7.0 s / 10.2 s |
| `processing_lag_trend` | `agg_lag_monthly` | 8.6 s / 10.4 s |

The dashboard does not run these: it reads the finished collections (`agg_monthly`, 113
documents, is read in about 3–5 ms).

**Explorer (the cube):**

| What | Time |
|---|---|
| First open of the Explorer in the browser (reads all 206,708 cube documents, builds the table, draws the page) | **about 8.4 s** |
| Each later filter change (the cube is cached; pandas sums the matching rows, charts redrawn) | **0.6–1.0 s** |
| Reading the 206,708 cube documents with pymongo, from the pipeline container, idle database (three tries) | 2.8 s, 2.9 s, 3.8 s, plus 2.2–2.8 s to build the pandas table |

So the first visit pays for reading the cube once; after that the filters work on the
cached table and do not touch MongoDB. The index on `year_month` is not used by this full
read; it is there for a narrower read by month.

## Index evidence

Measured on 2026-11-28 after the sync (database idle, `complaints` = 1,246,312 documents,
window 2017-05-01 .. 2026-10-01 exclusive). Reproduce with:

```bash
docker compose exec -T pipeline python -m database.index_evidence
```

The script runs three typical aggregations of `database/queries.py` with
`explain("executionStats")`, once as the query planner chooses and once forced to a full
collection scan with `hint({"$natural": 1})`. Each explain runs twice; the table shows the
second (warm cache) run. No index is dropped. The numbers are those of the query stage
(finding the documents); the `$group` that follows is the same work in both plans.

| Query | Plan | Winning plan (stages) | Index | nReturned | totalKeysExamined | totalDocsExamined | executionTimeMillis |
|---|---|---|---|---|---|---|---|
| Response mix for one state (TX) in the window (Q6 per state; same filter as Q4/Q5/Q7) | planner's choice | PROJECTION_SIMPLE > FETCH > IXSCAN | `state_1_date_received_1` | 169,594 | 169,594 | 169,594 | 903 |
| | forced collection scan | PROJECTION_SIMPLE > COLLSCAN | – | 169,594 | 0 | 1,246,312 | 3,450 |
| Count of "Closed with monetary relief" in the window (Q6/Q8) | planner's choice | COUNT_SCAN | `company_response_1_date_received_1` | 3,664 | 3,665 | 0 | 8 |
| | forced collection scan | COLLSCAN | – | 3,664 | 0 | 1,246,312 | 1,981 |
| Complaints per state, whole window (Q4; every question starts with this window) | planner's choice | PROJECTION_SIMPLE > FETCH > IXSCAN | `date_received_1` | 1,063,945 | 1,063,945 | 1,063,945 | 6,242 |
| | forced collection scan | PROJECTION_SIMPLE > COLLSCAN | – | 1,063,945 | 0 | 1,246,312 | 4,094 |

**Interpretation.** When the filter is selective, the compound indexes do what the
"equality first, range last" rule promises: for one state MongoDB reads only the 169,594 TX
documents of the window instead of all 1,246,312 (about 4x faster, 903 ms vs 3,450 ms), and
for one response category the count is answered from the index alone (`COUNT_SCAN`, 0
documents read, 8 ms vs 1,981 ms). The plain window match is the opposite case: it matches
85% of the collection, so the index cannot save reading the documents; the planner still
picks `date_received_1` and then fetches the documents one by one in date order, which was
**slower** (6,242 ms) than reading the whole collection sequentially (4,094 ms). That index
is kept because the window is the leading filter of the monthly trend queries and of
narrower date ranges (dashboard filters), where it is selective; for whole-window queries
the dashboard does not hit `complaints` at all (it reads the small `agg_*` collections,
above). These are single warm runs on one laptop: the ratios matter, not the exact
milliseconds.

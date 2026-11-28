# Performance

All numbers were **measured on one laptop, Docker Desktop, Spark in local mode**
(`local[*]`, `SPARK_DRIVER_MEMORY=2g`), on the real bulk file of November 2026. They are
single runs, not averages, and they change with the machine and with what else is running.
Treat them as orders of magnitude.

## Timings per step

| Step | Command | Input | Output | Time |
|---|---|---|---|---|
| Historical load | `python -m ingestion.historical_load data/complaints.csv.zip` | Local ZIP (~370 MB) | 1 raw object; scan: 1,243,359 Debt collection rows | **200 s** (SHA-256, upload to MinIO, one streaming scan of the CSV) |
| Spark job | `python -m processing.spark_job` | Newest raw snapshot | 1,241,453 curated rows, 1,906 quarantined (**0.15%**), 0 duplicates | **725 s** |
| MongoDB load | `python -m database.load_mongo` | Curated Parquet | 1,241,453 documents upserted into `complaints` | **1,125 s** |
| Aggregates | `python -m database.aggregates` | `complaints` + MinIO `quality/` | 11 collections (10 `agg_*` + `quality_reports`) | **~180 s** |
| Dashboard page | open a page | small `agg_*` collections | – | no scan of `complaints` (see below) |

Total for the heavy steps (process + load + aggregate): about **34 minutes**. This is why
the scheduler skips them on days when nothing new arrived (`docs/architecture.md`).

Notes on the numbers:

- **Spark (725 s)** includes downloading the ZIP from MinIO and unzipping it to
  `/tmp/cfpb_stage/` (several GB), reading the CSV with the explicit schema, validation,
  dedupe (a window over `complaint_id`) and writing Parquet partitioned by year/month back
  to MinIO through S3A. Every run is a full recompute.
- **MongoDB load (1,125 s)** is the slowest step: rows are streamed from Spark to Python
  (`toLocalIterator`) and written in batches of 1,000 `ReplaceOne` upserts. Every upsert
  also updates the 7 indexes on `complaints`. A second load of the same data inserts nothing,
  but it still reads and compares every document.
- **Aggregates (~180 s)**: each builder runs aggregation pipelines over the analysis window
  (~1.06M complaints). Since this change, a 12th collection
  (`raw_manifest`) is built too; it only lists a few MinIO objects, so it adds little time
  (not measured yet).
- The quality report of the measured run: 1,754 rows `sent_before_received`, 152 rows
  `unknown_state`, quality gate passed (limit 5%).

## Why the dashboard is fast

The dashboard never queries the 1.24M-document `complaints` collection. Each page reads a
few small pre-aggregated collections. Document counts on 2026-11-28:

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

Results are also cached in the dashboard for 5 minutes (`st.cache_data(ttl=300)`).

## Index evidence (to be measured)

> **Not measured yet.** Run this when no pipeline step is running (the MongoDB load and the
> aggregates use the same database). **No index is dropped**: the collection scan is forced
> with a hint, so the real indexes stay in place.

Goal: show that the compound index `state_1_date_received_1` makes a windowed state query
(the access pattern of Q4, Q5 and Q7) cheaper than a full collection scan.

Method:

1. Open `mongosh` in the MongoDB container:

   ```bash
   docker compose exec mongodb sh -c 'mongosh -u "$MONGO_INITDB_ROOT_USERNAME" -p "$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin cfpb'
   ```

2. Define the query: one state, inside the analysis window (use the `window_start` /
   `window_end` of `agg_overview`; on 2026-11-28 that is 2017-05-01 .. 2026-10-01 exclusive):

   ```js
   const q = { state: "TX", date_received: { $gte: ISODate("2017-05-01"), $lt: ISODate("2026-10-01") } };
   ```

3. With the index (MongoDB chooses it):

   ```js
   const a = db.complaints.find(q).explain("executionStats");
   ```

4. Forced collection scan (same query, index ignored):

   ```js
   const b = db.complaints.find(q).hint({ $natural: 1 }).explain("executionStats");
   ```

5. Print the numbers to compare:

   ```js
   [a, b].map(e => ({
     stage: e.queryPlanner.winningPlan.inputStage ? e.queryPlanner.winningPlan.inputStage.stage : e.queryPlanner.winningPlan.stage,
     indexName: e.queryPlanner.winningPlan.inputStage ? e.queryPlanner.winningPlan.inputStage.indexName : null,
     nReturned: e.executionStats.nReturned,
     totalKeysExamined: e.executionStats.totalKeysExamined,
     totalDocsExamined: e.executionStats.totalDocsExamined,
     executionTimeMillis: e.executionStats.executionTimeMillis
   }))
   ```

   If a field prints as `undefined` (the explain layout differs a little between query
   engines), read `a.queryPlanner.winningPlan` and `a.executionStats` directly.

6. Run steps 3–5 three times and write down the middle value of `executionTimeMillis`
   (the first run also warms the cache).

What to expect and to record in the table below: with the index the plan is `IXSCAN` on
`state_1_date_received_1` and `totalDocsExamined` ≈ `nReturned` (only the TX documents);
with the hint the plan is `COLLSCAN` and `totalDocsExamined` ≈ 1,241,453 (every document).

| Plan | Stage | nReturned | totalKeysExamined | totalDocsExamined | executionTimeMillis (median of 3) |
|---|---|---|---|---|---|
| With index | | | | | |
| Forced collection scan | | | | | |

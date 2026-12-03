# Presentation script (10 minutes, two speakers)

**Public Banking Complaints Data Platform** · Big Data Frameworks (020IABDM2) · Option 4: CFPB complaints about *Debt collection*

Slides: [`demo.html`](demo.html) (open in a browser, press `F` for full screen). One scene per section below, same order, same titles.

## How to use this file

Every section has four parts. They look different on purpose:

> **SAY · Name**
>
> The spoken text, in a grey quote box. Only this is read aloud. Short sentences, one idea each.
> Practise it until you can say it without reading.

**ON SCREEN**: the scene of `demo.html` and exactly which keys to press.

**NOTES (do not read aloud)**: what you must understand to stand behind the words and to answer questions:
the mechanism, exact numbers, file and function names, short definitions, likely questions. This is study material,
not a second script. Never read it to the audience.

**WHO BUILT IT (git)**: who authored the commits for this topic on `main`, and when.

Rules we followed:

- Each topic is said **once**. No section repeats a point made earlier. If someone asks about an earlier point, answer it in the questions.
- We **take turns all the way through**: Malak, Zahraa, Malak, Zahraa … (12 sections, 6 each). The speaker order is by turn-taking only. It does **not** say who wrote the code; the git lines do that.
- Spoken numbers are rounded ("about one and a quarter million"); the screen shows the exact value.
- Each section ends with a handoff line to the other speaker. The next speaker starts by answering it.

## Timing

Target: **10:00** in total, demo included. Speech is about 9 minutes at a calm 128 words per minute; the rest is
for pauses and key presses. Words were counted with a script (spoken text only).

| # | Speaker | Topic | Demo scene | Key presses in scene | Seconds | Clock at end | Spoken words |
|---|---|---|---|---|---|---|---|
| 1 | Malak | The whole pipeline in one picture | 1 | 1 step | 38 | 0:38 | 66 |
| 2 | Zahraa | The data and our questions | 2 | 1 + 2 steps | 50 | 1:28 | 98 |
| 3 | Malak | Collect: three routes in | 3 | 1 + 2 steps | 56 | 2:24 | 109 |
| 4 | Zahraa | Store: the raw layer | 4 | 1 + 1 step | 45 | 3:09 | 87 |
| 5 | Malak | Clean: Spark and the quality gate | 5 | 1 + 2 steps | 60 | 4:09 | 120 |
| 6 | Zahraa | Serve: MongoDB | 6 | 1 + 2 steps | 54 | 5:03 | 105 |
| 7 | Malak | Automate: the daily run | 7 | 1 + 1 step | 49 | 5:52 | 95 |
| 8 | Zahraa | Package: Docker Compose | 8 | 1 + 1 step | 48 | 6:40 | 92 |
| 9 | Malak | Answers: sub-issues and states | 9 | 1 + 1 step | 56 | 7:36 | 109 |
| 10 | Zahraa | Answers: company responses | 10 | 1 + 2 steps | 57 | 8:33 | 112 |
| 11 | Malak | Trust: tests and real problems | 11 | 1 + 1 step | 43 | 9:16 | 82 |
| 12 | Zahraa | Delivered, limits, next | 12 | 1 + 1 step | 44 | 10:00 | 87 |
| | | | | **28 presses** | **600** | | **1,162** |

| Speaker | Sections | Spoken words | Speaking time at 128 wpm |
|---|---|---|---|
| Malak | 1, 3, 5, 7, 9, 11 | 581 | about 4 min 32 s (budget 302 s with key presses) |
| Zahraa | 2, 4, 6, 8, 10, 12 | 581 | about 4 min 32 s (budget 298 s with key presses) |

The two speakers have the same number of spoken words (581 each; 0 % difference). Seconds = spoken words at 128 words per minute plus about 4–5 s per section for key presses and a breath.

**Keys.** `→`, `↓`, `Space` or `PageDown` = next step or next scene. `←`, `↑`, `PageUp` = back. `F` = full screen,
`P` = present mode (hides the buttons in the top bar), `T` = light/dark theme, `Home`/`End` = first/last scene. "1 + 2 steps" = one press to enter the scene, then two presses
inside it. The **first** press of the talk (scene 1, step 1) also starts the elapsed-time clock in the top bar
(target 10:00). Each scene shows whose turn it is and the time the clock should show when the scene ends.

## Who built what: how to read the git lines

- The numbers come from `git log main` on the paths of each topic. Merge commits are not counted per topic; they are listed once below.
- **Git records the commit author and the date, not who ran `git push`.** So these tables show authors.
- Work done together on one laptop is recorded under that laptop's git name, even when both of us worked on it.
- "Zahraa Itawi" and "zahraaitawi25" are the same person (same e-mail address); both are shown as Zahraa.
- The first commit (`6db822b`, 2026-11-21, "Initial project setup") created the skeleton of every folder, so it appears in almost every topic.

Overall, on `main` (58 commits, 2026-11-21 to 2026-12-01):

| Author | Commits | Of which merges | First commit | Last commit |
|---|---|---|---|---|
| Malak | 47 | 1 (`cbb3856`, merge of main into `malak/pipeline`) | 2026-11-21 | 2026-12-01 |
| Zahraa ("Zahraa Itawi" 8 + "zahraaitawi25" 3) | 11 | 5 (2 local merges; pull requests #1, #2, #3 merged on GitHub on 2026-11-22) | 2026-11-21 | 2026-11-22 |

The three pull-request merges (`b805abd`, `6a23ddb`, `04e8c90`) were made on GitHub under "zahraaitawi25"; their committer is GitHub.

---

## 1 · Malak · The whole pipeline in one picture

`38 s · clock 0:00 → 0:38 · 66 words`

> **SAY · Malak**
>
> Good morning. Our whole project, in one sentence.
> Once a day, our platform collects a public complaints file from a US government agency, keeps an untouched copy, cleans it with Spark, serves it from MongoDB, and turns it into answers on a dashboard.
> Everything runs in Docker, on one laptop.
> I'm Malak, this is Zahraa, and we will take turns.
> Zahraa, what is in this file?

**ON SCREEN**: Scene 1 "One picture: the whole pipeline". Press `→` once as you start speaking: this starts the clock
and draws the frame "Docker Compose · one laptop" and the arc "scheduler · once a day" around the pipeline. Then `→` to go to scene 2 at the handoff.

**NOTES (do not read aloud)**

- The picture reads left to right: CFPB → collect (Python) → MinIO raw → Spark (curated + quality) → MongoDB → Streamlit dashboard. The labels on the arrows say what flows: "ZIP file" (CFPB → collectors), "same bytes" (into the raw layer, untouched), "CSV rows" (Spark reads the unzipped CSV), "Parquet" (curated rows into the loader), "summaries" (small `agg_*` tables to the dashboard).
- "Batch platform" = data is processed in daily chunks, not record by record. The brief excludes streaming, machine learning and text analysis (NLP).
- Likely question: *"Why not streaming?"* CFPB republishes the file once a day, so data arrives in daily batches anyway; the brief asks for batch plus scheduled incremental ingestion.

**WHO BUILT IT (git)**: paths `README.md`, `docs/architecture.md`. Malak 7 commits, Zahraa 1; 2026-11-21 to 2026-12-01.
Key commits: 2026-11-21 Malak "Initial project setup: structure, Docker Compose, smoke tests" · 2026-11-21 Zahraa "database: add indexes and schema validator for complaints (Z2)" (index section of `architecture.md`) · 2026-11-28 Malak "docs: README rewritten for the finished platform" · 2026-11-28 Malak "docs: architecture matches the code; daily-run sequence and failure behaviour".

---

## 2 · Zahraa · The data and our questions

`50 s · clock 0:38 → 1:28 · 98 words`

> **SAY · Zahraa**
>
> It is the Consumer Complaint Database of the CFPB, the US agency that protects people in money matters.
> When someone has a problem with a bank or a lender, they can complain, and the complaint is published.
> It holds millions of complaints and is republished every day as one big ZIP file.
> We take one product: debt collection. These are the companies that call you about money you may or may not owe.
> The brief points us to three themes: sub-issues, states, and company responses.
> We turned them into eight questions. Malak, how do we get the file?

**ON SCREEN**: Scene 2 "The data and our questions". `→` enters the scene (the database and our slice).
`→` shows the three themes. `→` shows the eight questions Q1–Q8.

**NOTES (do not read aloud)**

- CFPB = Consumer Financial Protection Bureau. Source file: `complaints.csv.zip`, about 370 MB compressed, all products, republished daily. 15 columns (the export had 18 before; see section 11).
- Our filter: `Product = "Debt collection"` (`CFPB_PRODUCT`). Key columns: `issue`, `sub_issue`, `sub_product` (type of debt), `state`, `company_response`, `timely`, `complaint_id`.
- The 8 questions (`docs/questions.md`, frozen): **A. Sub-issues** Q1 largest issues and sub-issues · Q2 monthly trend of the top 5 sub-issues · Q3 issue mix by type of debt. **B. States** Q4 volume per state, raw and per 100,000 residents · Q5 states whose issue mix differs most from the national mix. **C. Responses** Q6 how complaints are closed · Q7 share with a timely response, by state and month · Q8 relief by issue.
- Metrics M1–M10 and six rules R1–R6 are in `docs/metrics.md` (analysis window, nulls apart, groups under 100 hidden, limitations note on every chart).
- Likely question: *"Why not ask which company is the worst?"* Counts per company follow company size and market share, and complaints are not verified, so the question cannot be answered fairly.

**WHO BUILT IT (git)**: paths `docs/questions.md`, `docs/metrics.md`, `docs/data_dictionary.md`, `tests/sample/`, `ingestion/make_sample.py`, `ingestion/make_synthetic_sample.py`. Malak 5 commits, Zahraa 3; 2026-11-21 to 2026-11-29.
Key commits: 2026-11-21 Zahraa "docs: finalise analytical questions and metric definitions (Z1)" · 2026-11-21 Zahraa "docs: mark questions and metrics as final" · 2026-11-21 Malak "data: real CFPB sample and 15-column CSV layout" · 2026-11-22 zahraaitawi25 merged pull request #1 "zahraa/questions-metrics" on GitHub.

---

## 3 · Malak · Collect: three routes in

`56 s · clock 1:28 → 2:24 · 109 words`

> **SAY · Malak**
>
> We have three routes, tried in order.
> Route one is the CFPB API. From our network, it answers HTTP 403: access refused.
> We do not disguise our client, and we accept the no.
> Route two is the official daily file. Before downloading about 370 megabytes, we ask the server one cheap question: is this still the version we have?
> That is a conditional GET. Same version, and we download nothing.
> Route three is a local inbox: a file that a person drops in by hand.
> And to know what is new, we keep a high-water mark: the newest complaint date we already hold.
> Zahraa, where does the file land?

**ON SCREEN**: Scene 3 "Collect: three routes in". `→` enters with route 1 (API, 403). `→` shows route 2 (bulk file,
conditional GET). `→` shows route 3 (local inbox) and the high-water mark.

**NOTES (do not read aloud)**

- Route 1: `ingestion/api_collector.py`. 403 raises `AccessBlocked`, exit code 3, status `blocked`, not retried. User-Agent: `cfpb-debt-collection-student-project/0.1 (university coursework)`. Tested 2026-11-27 and 2026-11-28: every request refused.
- Route 2: `ingestion/historical_load.py`. The file host refuses a HEAD request (403) but accepts GET, so `download_zip()` sends a **conditional GET** (`If-None-Match` with the ETag, `If-Modified-Since`). ETag = a version marker the server puts on a file. Equal headers or HTTP 304 = unchanged, body not read. Downloads retry and resume (HTTP Range).
- Route 3: `data/complaints.csv.zip` (`CFPB_LOCAL_ZIP`), used only if the URL is refused.
- High-water mark: `state/high_water_mark.json`, newest `date_received` stored (moved from 2026-11-20 to 2026-11-28). The API collector starts 3 days before it (`CFPB_API_OVERLAP_DAYS`) because complaints are published late; Spark removes the overlap duplicates. This is the **bounded incremental collection**: from mark − 3 days to tomorrow, one day at a time, 100 records per page.
- Likely question: *"Did you try to get around the 403?"* No. The bulk file is official and has the same complaints.

**WHO BUILT IT (git)**: paths `ingestion/api_collector.py`, `ingestion/historical_load.py`. Malak 5 commits; 2026-11-21 to 2026-11-29.
Key commits: 2026-11-21 Malak "ingestion: historical load, incremental API collector, daily scheduler" · 2026-11-28 Malak "ingestion: collector reports 'blocked' (exit 3) when the API refuses access" · 2026-11-28 Malak "ingestion: daily bulk snapshot with cheap change check, resume and retention" · 2026-11-29 Malak "ingestion: a second file on the same day no longer overwrites the first".

---

## 4 · Zahraa · Store: the raw layer

`45 s · clock 2:24 → 3:09 · 87 words`

> **SAY · Zahraa**
>
> It lands in our data lake, MinIO, which speaks the same language as Amazon S3.
> The raw layer keeps it exactly as it arrived, byte for byte.
> Each file gets a SHA-256 fingerprint. Same fingerprint, same file, so we never store it twice.
> Files sit in dated folders, and we keep the two newest copies.
> Next to them, every step writes a run log: what it did, how long it took, and the error if it failed.
> Nothing fails in silence. Malak, time to clean it up.

**ON SCREEN**: Scene 4 "Store: the raw layer". `→` enters with the object tree of `raw/`. `→` shows the `state/`
folder with the high-water mark and the run logs.

**NOTES (do not read aloud)**

- Bucket `cfpb` (created by the one-shot `minio-init` service). Raw objects: `raw/historical/ingest_date=2026-11-22/complaints.csv.zip` (370.4 MB, from the local inbox) and `raw/historical/ingest_date=2026-11-28/complaints.csv.zip` (373.1 MB, from the CFPB URL). `raw/api/…` is empty because the API refuses us.
- Object metadata: `sha256`, `source`, `run_id`, and for URL downloads the server's ETag and Last-Modified (used the next day for the "nothing new?" check).
- Retention: `RAW_SNAPSHOT_KEEP = 2`; the newest is never deleted (`apply_retention()`).
- Run logs: `state/run_logs/<step>/<run_id>.json` (status, times, details, error), written by `RunLog` in `ingestion/common/state.py`, also when the step fails.
- The dashboard's "Raw layer files" table is the **raw manifest**: MongoDB collection `raw_manifest`, one document per raw object with size and SHA-256 (built by `build_raw_manifest()`).
- Likely question: *"Why keep raw if Spark recomputes everything?"* So we can rebuild every later layer without downloading again, and as proof of what we received.

**WHO BUILT IT (git)**: paths `ingestion/common/` (MinIO helpers, run logs, high-water mark), `config/minio-init.sh`. Malak 4 commits; 2026-11-21 to 2026-11-28.
Key commits: 2026-11-21 Malak "Initial project setup: structure, Docker Compose, smoke tests" (bucket script) · 2026-11-21 Malak "ingestion: historical load, incremental API collector, daily scheduler" (run logs, mark) · 2026-11-28 Malak "ingestion: daily bulk snapshot with cheap change check, resume and retention" · 2026-11-28 Malak "raw-layer manifest and newest-complaint date on the dashboard" (`raw_manifest`).

---

## 5 · Malak · Clean: Spark and the quality gate

`60 s · clock 3:09 → 4:09 · 120 words`

> **SAY · Malak**
>
> We clean it with PySpark, the Python side of Apache Spark, which reads the multi-gigabyte file in parallel.
> First, it keeps only debt collection. Then it applies an explicit schema, so every column has a fixed type.
> Then five validation rules. A row that breaks a rule is not deleted. It goes to quarantine, with the reason.
> Then deduplication: one row per complaint ID.
> The result: about one and a quarter million rows in, nineteen hundred in quarantine, mostly a date sent before the date received.
> Clean rows are saved as Parquet, split by year and month.
> And a safety gate: if more than five percent go to quarantine, Spark stops and yesterday's clean data stays.
> Zahraa, over to you.

**ON SCREEN**: Scene 5 "Clean: Spark and the quality gate". `→` enters with the rows through the layers (the numbers count up) and the five Spark steps.
`→` opens the quarantine reasons. `→` shows the quality gate (0.15 % against the 5 % limit).

**NOTES (do not read aloud)**

- Files: `processing/spark_job.py` (job), `transform.py` (one rule per function), `quality.py` (report, gate), `schema.py` (`RAW_SCHEMA`, `CURATED_SCHEMA`). Spark runs in **local mode** (`local[*]`: all cores of one machine, no cluster).
- Run of 2026-11-28: **1,248,220** debt collection rows → **1,908** quarantined (**1,754** "sent before received" + **154** "unknown state") → **1,246,312** valid → **0** duplicates → **1,246,312** curated. 1,908 ÷ 1,248,220 = **0.15 %**.
- The five rules: malformed row, missing complaint id, missing date received, date sent before date received, unknown state code. An empty state is allowed and reported apart.
- Dedupe: a window function over `complaint_id`, newest ingestion first, API before bulk file on a tie. 0 duplicates because only the bulk file was used.
- Output in MinIO: `curated/complaints/year=YYYY/month=M/` (Parquet: typed, compressed, column-oriented), `quarantine/run_id=<id>/`, `quality/run_id=<id>.json`.
- Gate: `DEFAULT_MAX_QUARANTINE_SHARE = 0.05`. Above it: report and quarantine are written, curated is **not** overwritten, exit code 4.
- Likely question: *"Why not pandas?"* pandas holds the whole table in memory; Spark streams the file in partitions, and the same code could run on a cluster.

**WHO BUILT IT (git)**: path `processing/`. Malak 7 commits; 2026-11-21 to 2026-11-29.
Key commits: 2026-11-21 Malak "processing: transformations, validation rules and quality report" · 2026-11-21 Malak "processing: Spark job raw -> curated with MinIO (S3A) and quality gate" · 2026-11-29 Malak "spark job: safe sample runs, own exit code for the quality gate, stage cleanup".

---

## 6 · Zahraa · Serve: MongoDB

`54 s · clock 4:09 → 5:03 · 105 words`

> **SAY · Zahraa**
>
> The clean rows go into MongoDB, one document per complaint.
> The document ID is the complaint ID, and we upsert: update it if it exists, insert it if not.
> After a full load, a sync deletes complaints that CFPB removed from its file. It found eighty-one. A safety limit stops it above one percent.
> Seven indexes follow our questions, and we measured them. For one state: under one second instead of three and a half.
> Finally, aggregation pipelines group and count inside MongoDB and save small summary tables.
> The dashboard reads only those, so every click is instant.
> Malak, who starts all this every day?

**ON SCREEN**: Scene 6 "Serve: MongoDB". `→` enters with one complaint document and the upsert and sync counts.
`→` shows the index timing bars. `→` shows the aggregation into small `agg_*` collections.

**NOTES (do not read aloud)**

- Loader: `database/load_mongo.py`. `ReplaceOne(..., upsert=True)` in batches of 1,000, `_id` = complaint id. Load of 2026-11-28: 4,940 inserted, 1,241,372 matched, 0 rejected.
- **The 81**: before that load MongoDB had 1,241,453 complaints; the new file matched only 1,241,372 of them. 1,241,453 − 1,241,372 = 81 complaints that CFPB had removed. The loader then only upserted, so they stayed. Fix: `remove_stale()` deletes documents not written by this load, unless more than 1 % (`LOAD_MAX_DELETE_SHARE`); then it deletes nothing and marks the run `partial`. Sync load 2026-11-28 22:12: stale_found 81, deleted 81 → `complaints` = **1,246,312** = curated.
- Indexes (7 with `_id`): `date_received`; `state + date_received`; `issue + sub_issue + date_received`; `sub_product + date_received`; `company_response + date_received`; `company`. Rule: equality field first, date range last.
- Measured (`database/index_evidence.py`, `docs/performance.md`): one state (TX) **903 ms** with the index vs **3,450 ms** full scan; count of monetary relief **8 ms** (answered from the index alone) vs **1,981 ms**. Honest part: for the whole window (85 % of documents) the date index was slower, 6,242 vs 4,094 ms: an index only helps a selective filter.
- One aggregation, for the brief: `top_sub_issues()` in `database/queries.py` runs `$match` (the window) → `$group` (issue, sub-issue) → count; `database/aggregates.py` saves the 7 rows as `agg_issue`. 10 `agg_*` collections, 1 to 565 documents each.
- Also: a `$jsonSchema` validator refuses bad documents; each `agg_*` is built as `<name>__tmp` and renamed over the old one (atomic swap). Both are named in section 12.

**WHO BUILT IT (git)**: paths `database/load_mongo.py`, `database/mongo_client.py`, `database/aggregates.py`, `database/index_evidence.py`. Malak 8 commits, Zahraa 3; 2026-11-21 to 2026-11-29.
Key commits: 2026-11-21 Zahraa "database: add indexes and schema validator for complaints (Z2)" · 2026-11-21 Zahraa "database: load sample into MongoDB with idempotent upserts and run log (Z3)" · 2026-11-22 Zahraa "database: reuse Spark job cleaning, read curated layer from MinIO" · 2026-11-28 Malak "aggregates: sub-issue, overview and quality-report collections" · 2026-11-29 Malak "loader: keep MongoDB in sync with the curated layer (remove stale complaints)" · 2026-11-29 Malak "performance: measured index evidence and timings of both real runs".

---

## 7 · Malak · Automate: the daily run

`49 s · clock 5:03 → 5:52 · 95 words`

> **SAY · Malak**
>
> Nobody. A scheduler wakes up every day at two in the morning, world time, and runs four steps: collect, process, load, aggregate.
> On most days, nothing is new. The file check says "unchanged", so the three heavy steps are skipped, and the run ends in about ten seconds.
> When CFPB publishes a new file, every step runs: about an hour on our laptop.
> Each step reports an exit code. Three means blocked. Four means the quality gate stopped us.
> Run it again by hand, and nothing is duplicated.
> Zahraa, what holds all these parts together?

**ON SCREEN**: Scene 7 "Automate: the daily run". `→` enters on the "Nothing new" path (heavy steps grey, 10 s).
`→` switches to the "New file" path (all steps run, 3,957 s). You can also click the two switch buttons.

**NOTES (do not read aloud)**

- `ingestion/scheduler.py`, service `scheduler`. `PIPELINE_RUN_AT` = 02:00 UTC; `PIPELINE_STEPS` = collect, process, load, aggregate. Each step runs as its own process (`python -m …`); the run stops at the first failure.
- Real "nothing new" run, 2026-11-29: collect blocked → snapshot (conditional GET) unchanged → process, load, aggregate skipped → **10.41 s**.
- Real "new file" run, 2026-11-28: collect blocked → snapshot downloaded 373 MB → process → load → aggregate: **3,957 s** (66 min). Per step (`docs/performance.md`): snapshot 1,653 s (with the download), Spark 1,299 s, load 738 s, aggregates about 207 s.
- Exit codes: 0 ok · 2 failed · 3 blocked (only collect/snapshot) · 4 quality gate failed (only process). A failed day does not stop the loop; MongoDB keeps yesterday's data.
- Why a rerun is safe (idempotent = running twice gives the same result as once): same file → same SHA-256 → no upload; same complaint ids → upsert replaces; aggregates are swapped. `--force` runs the heavy steps even when nothing is new.
- Manual run: `docker compose exec -T pipeline python -m ingestion.scheduler --once`.
- Likely question: *"Why not Airflow or cron?"* One daily chain of four steps; Airflow would add a database, a web server and its own scheduler. Our loop is plain, tested Python.

**WHO BUILT IT (git)**: paths `ingestion/scheduler.py`, `Makefile`. Malak 8 commits; 2026-11-21 to 2026-11-29.
Key commits: 2026-11-21 Malak "ops: scheduler service and pipeline Makefile targets" · 2026-11-28 Malak "scheduler: fall back to the daily snapshot and skip heavy steps when nothing is new" · 2026-11-29 Malak "scheduler: live step output, quality-gate result, no stale data after a failed day".

---

## 8 · Zahraa · Package: Docker Compose

`48 s · clock 5:52 → 6:40 · 92 words`

> **SAY · Zahraa**
>
> Docker Compose. One file describes six services: MinIO, a small job that creates its bucket, MongoDB, the pipeline, the scheduler, and the dashboard.
> They share one private network and find each other by name.
> We build two images. Why two? Spark needs NumPy version one. The dashboard's data library, pyarrow, needs NumPy two. One image cannot hold both.
> The data lives in two volumes, so it survives a restart. Health checks decide the start order.
> And to start everything, one command: docker compose up.
> Malak, so what does the data tell us?

**ON SCREEN**: Scene 8 "Package: Docker Compose". `→` enters with the container map (labelled connections:
protocol and port). `→` highlights the two built images and the two volumes.

**NOTES (do not read aloud)**

- Services: `minio` (ports 9000 S3 API, 9001 web console), `minio-init` (one-shot: creates bucket `cfpb` and 5 prefixes, exits 0), `mongodb` (27017), `pipeline` (idle; we run commands in it), `scheduler` (same image, runs the daily loop), `dashboard` (Streamlit, 8501). On the team laptop the host ports are 8502 and 27018 (set in `.env`); inside Docker the defaults stay.
- Images we build: `cfpb-platform/pipeline:0.1.0` (Python 3.11, Java 17, PySpark 3.5.9, NumPy 1.26.4, S3A jars) and `cfpb-platform/dashboard:0.1.0` (Streamlit 1.66.1, pyarrow 26.0.1, NumPy 2.1.3). Pulled: `pgsty/minio`, `pgsty/mc`, `mongo:7.0.45`.
- Volumes: `minio-data`, `mongo-data`. `docker compose down` keeps them; `down -v` deletes all data.
- Start order (`depends_on`): minio healthy → minio-init exits 0 → pipeline, scheduler (also need mongodb healthy); dashboard needs mongodb healthy. The scheduler's health check is a heartbeat file younger than 3 minutes.
- Start: `docker compose up -d --build` (= `make up`).
- Likely question: *"Why not Kubernetes?"* Kubernetes is for many machines; on one laptop Compose gives the same reproducibility with much less to run.

**WHO BUILT IT (git)**: paths `docker-compose.yml`, `Dockerfile`, `dashboard/Dockerfile`, `requirements-*.txt`, `config/.env.example`. Malak 11 commits; 2026-11-21 to 2026-11-29.
Key commits: 2026-11-21 Malak "Initial project setup: structure, Docker Compose, smoke tests" · 2026-11-22 Malak "build: keep downloads between Docker build attempts; first real run" · 2026-11-22 Malak "ops: realistic MongoDB healthcheck timeout" · 2026-11-28 Malak "dashboard image: NumPy 2 so pyarrow works".

---

## 9 · Malak · Answers: sub-issues and states

`56 s · clock 6:40 → 7:36 · 109 words`

> **SAY · Malak**
>
> First, one rule. We analyse complaints from May 2017 to September 2026.
> Why May 2017? In April 2017, CFPB changed its list of issues, so older complaints use other names.
> Why stop in September? The last two months are still incomplete.
> That is just over one million complaints.
> Now the answers. Almost half, forty-six percent, say the debt is not owed. The top sub-issue is "Debt is not yours": twenty-six percent.
> For states, raw counts follow population, so Texas is first. So we divide by population.
> Per hundred thousand residents, Georgia is highest, at about 786. Vermont is lowest, at about 56.
> Zahraa, and how do the companies answer?

**ON SCREEN**: Scene 9 "Answers: sub-issues and states". `→` enters with the window bar and the issue bars (Q1).
`→` shows the state tile map per 100,000 residents (Q4). Hover a bar or a tile for exact values.

**NOTES (do not read aloud)**

- Window: **2017-05-01 to 2026-09-30**, **1,063,945** complaints (rules R2, R3; `analysis_window()` in `database/queries.py`). The CFPB revised the debt collection issues and sub-issues on 24 April 2017. Window end = last day of month M − 2 (M = month of the newest complaint, November 2026). Loaded in total: 1,246,312.
- Q1: "Attempts to collect debt not owed" **46.09 %** (490,420 ÷ 1,063,945). "Debt is not yours" **26.16 %** of complaints with a sub-issue (278,316 ÷ 1,063,944).
- Q2: all debt collection complaints grew from about 4,200 to about 27,100 per month (first vs last 12 months, ×6.4); "Threatened or suggested your credit would be damaged" grew most (×34). Say "more published complaints", not "more problems".
- Q3: "Attempts to collect debt not owed" is 32.3 % of payday loan debt complaints but 57.8 % of telecommunications debt complaints.
- Q4: per 100,000 = complaints ÷ (Census 2020 population ÷ 100,000), 50 states + DC (`database/reference/state_population.json`). Georgia **786.05** (84,201 complaints), Vermont **56.45** (363). Raw counts: Texas 169,594 first.
- Q5: West Virginia "Written notification about debt" 45.2 % vs 21.9 % nationally = **+23.3 percentage points** (a percentage point is the plain difference between two percentages, not "23 % more").
- Never say "Georgia has the worst debt collectors": it is a complaint rate.

**WHO BUILT IT (git)**: paths `database/queries.py`, `database/reference/`, `dashboard/pages/1_Sub_issues.py`, `dashboard/pages/2_States.py`. Malak 7 commits; 2026-11-21 to 2026-11-29.
Key commits: 2026-11-28 Malak "analysis: state queries Q4-Q5 and dashboard aggregates (section B)" (with the Census population file) · 2026-11-28 Malak "analysis: sub-issue queries Q1-Q3 and overview numbers (section A)" · 2026-11-28 Malak "dashboard: sub-issues page (Q1-Q3)" · 2026-11-28 Malak "dashboard: states page (Q4-Q5)".

---

## 10 · Zahraa · Answers: company responses

`57 s · clock 7:36 → 8:33 · 112 words`

> **SAY · Zahraa**
>
> Mostly with words. Seventy-eight percent of complaints are closed with an explanation only.
> About twenty-one percent get some relief, but almost all of it is not money: for example, a corrected credit report. Money back is only a third of one percent.
> Companies report a timely answer for almost ninety-seven percent.
> Relief is highest for "written notification about debt", and lowest for threats of legal action.
> Now, what these numbers do not prove. They are published complaints. CFPB does not verify them, and people choose to complain.
> Relief and timeliness are what the company reports. So we never rank companies.
> Malak, with so many moving parts, why should anyone trust the pipeline?

**ON SCREEN**: Scene 10 "Answers: company responses". `→` enters with the response categories (Q6).
`→` shows the timely line by month (Q7) and relief by issue (Q8). `→` shows the "What this does not prove" box.

**NOTES (do not read aloud)**

- Denominator for Q6 and Q8: **1,063,599 final responses** ("In progress" 343 and 3 with no response are left out). Closed with explanation **77.85 %**, non-monetary relief **20.67 %**, untimely **1.14 %**, monetary relief **0.34 %**. Relief rate = 20.67 + 0.34 = **21.0 %** (metric M9).
- Q7: **96.9 %** timely (1,031,208 ÷ 1,063,945, all complaints have a timely value). By month between 93.79 % (2017-11) and 98.73 % (2024-06). Lowest state Maine 88.5 %.
- Q8: highest relief "Written notification about debt" **24.41 %**; lowest "Took or threatened to take negative or legal action" **15.65 %**; monetary relief at most 0.64 % ("Communication tactics").
- Non-monetary relief = a fix that is not money, such as correcting a credit report or stopping collection.
- Rule R6: every dashboard chart carries the note "Published complaints only; counts do not measure company quality, market share or the true prevalence of problems." Companies appear only as "number of published complaints".
- Likely question: *"Did companies help 21 % of consumers?"* No: 21 % of final responses are *reported by the company* as closed with relief.

**WHO BUILT IT (git)**: paths `dashboard/pages/3_Responses.py`, `dashboard/app.py`, `dashboard/common.py`, `analytics/`. Malak 8 commits; 2026-11-21 to 2026-11-29. (The Q6–Q8 queries are in `database/queries.py`: 2026-11-28 Malak "analysis: company response queries Q6-Q8 and aggregates (section C)".)
Key commits: 2026-11-28 Malak "dashboard: shared helpers and home page" · 2026-11-28 Malak "dashboard: company responses page (Q6-Q8)" · 2026-11-28 Malak "analytics: analysis notebook answering Q1-Q8 on the real data" · 2026-11-29 Malak "dashboard: readable analysis window tile, all Q8 issue labels, taller Q2 line chart".

---

## 11 · Malak · Trust: tests and real problems

`43 s · clock 8:33 → 9:16 · 82 words`

> **SAY · Malak**
>
> Because we test it: 119 automated test cases.
> Fake servers let us replay a 403 or a broken download in seconds.
> Three real problems taught us most.
> One: CFPB quietly dropped three columns. Spark reads columns by position, so data would shift. Now Spark checks the header and fails loudly.
> Two: one failed night could leave the dashboard behind. A pending flag now forces a catch-up.
> Three: the MinIO images we used disappeared. We moved to a maintained build.
> Zahraa, to close?

**ON SCREEN**: Scene 11 "Trust: tests and real problems". `→` enters with the test counts. `→` shows the three problem cards.

**NOTES (do not read aloud)**

- Tests: 106 test functions, about **119 test cases** with parameters (commit 2026-11-29 "… (119 tests pass)"). Run with `make test` (= `docker compose exec -T pipeline pytest -v tests`). `tests/fakes.py` has `FakeMinio`, an in-memory MinIO; HTTP is faked. MongoDB tests use their own databases (`cfpb_test`, …) and the end-to-end test its own bucket `cfpb-e2e-test`, so real data is never touched.
- Problem 1, columns: the export went from 18 to 15 columns (narrative, consent, disputed removed), found on 2026-11-21. `RAW_SCHEMA` follows the new header, the three columns stay as always-empty columns in the curated contract, and `enforceSchema=false` makes Spark compare header names (`processing/schema.py`).
- Problem 2, stale dashboard: a new file arrives, Spark fails; next day the file is "unchanged", so the heavy steps were skipped and MongoDB stayed behind. Fix: `state/pipeline_pending.json`, written when new data lands and deleted only when process, load and aggregate all succeed (`ingestion/scheduler.py`).
- Problem 3, images: MinIO Inc. stopped publishing community images in late 2025. We use `pgsty/minio` and `pgsty/mc`, a maintained build of the same open-source code, pinned by release tag (comment at the top of `docker-compose.yml`).
- Other real problems, if asked: slow network broke the Docker build (BuildKit cache mounts); MongoDB looked "unhealthy" on a busy laptop (health check timeout 30 s); a sample run could overwrite real data (now refused, exit 2).

**WHO BUILT IT (git)**: path `tests/`. Malak 19 commits, Zahraa 3; 2026-11-21 to 2026-11-29.
Key commits: 2026-11-21 Malak "ingestion: historical load, incremental API collector, daily scheduler" (ingestion tests with fakes) · 2026-11-21 Malak "processing: transformations, validation rules and quality report" · 2026-11-21 Zahraa "database: add indexes and schema validator for complaints (Z2)" (index tests) · 2026-11-21 Zahraa "database: load sample into MongoDB with idempotent upserts and run log (Z3)" (load tests) · 2026-11-29 Malak "scheduler: live step output, quality-gate result, no stale data after a failed day" (pending flag tests).

---

## 12 · Zahraa · Delivered, limits, next

`44 s · clock 9:16 → 10:00 · 87 words`

> **SAY · Zahraa**
>
> Everything the brief asked for is running, and we added extras.
> Four we have not shown: a schema check inside MongoDB, an atomic swap so the dashboard never sees half a table, no percentages for groups under one hundred complaints, and a study guide.
> Two limits remain. Spark reprocesses the whole file every time, on one laptop. And nothing stops a manual run from overlapping the nightly one.
> Next, we would process only the new data.
> From a public file to honest answers, every day. Thank you.

**ON SCREEN**: Scene 12 "Delivered, limits, next". `→` enters with the two columns "The brief asked" / "We added".
`→` shows the two limitations and the next improvement. End of the talk.

**NOTES (do not read aloud)**

- Required (from the brief): batch historical load and scheduled incremental ingestion, raw layer with run metadata, Spark processing with quality checks, MongoDB serving with indexes and aggregations, a dashboard that answers the questions, Docker Compose.
- Extras in this repo: three-route fallback with conditional GET; loader sync with a 1 % safety limit; atomic swap of the `agg_*` collections (`__tmp` then rename); `$jsonSchema` validator (`validationAction: "error"`); small-group rule R5 (`MIN_GROUP_SIZE = 100`); per-100,000 rates with Census 2020 population (optional in the brief); CSV download under every table; the study guide `docs/project_guide.html`; measured index evidence.
- Limitation 1: every run is a full recompute. On 2026-11-28 only 4,940 complaints were new, but Spark took 1,299 s and the load 738 s. Limitation 2: no lock between the `scheduler` container and a manual `--once` run (`docs/project_guide.html`, section 14). Not chosen because already said: the API refusal (section 3) and unverified complaints (section 10).
- Next improvement: incremental Spark, i.e. process only new or changed partitions (and then load only changed documents).
- Likely question: *"How would this scale?"* Spark's master setting from `local[*]` to a cluster, MinIO distributed or real S3, MongoDB as a replica set; the code uses DataFrames and S3A paths, so the logic does not change.

**WHO BUILT IT (git)**: paths `docs/performance.md`, `docs/project_guide.html`, `docs/demo_script.md`, `docs/demo.html`. Malak 8 commits; 2026-11-28 to 2026-12-01. (The extras themselves were built in the commits listed in sections 3, 6 and 9.)
Key commits: 2026-11-28 Malak "docs: 10-minute demo script and measured performance figures" · 2026-11-29 Malak "docs: project study guide (self-contained HTML)" · 2026-11-29 Malak "docs: study guide reworked around a dashboard tour".

---

## The brief's minimum demonstration, mapped to the sections

The brief allows 15 minutes plus 5 for questions; this script is cut to the 10 minutes we asked for.

| Brief item | Covered in |
|---|---|
| Architecture | 1 (one picture), 8 (containers) |
| Historical ingestion and the raw manifest | 3 (bulk file), 4 (raw files with size and SHA-256 = `raw_manifest`) |
| A bounded incremental collection | 3 (high-water mark − 3 days to tomorrow), 7 (daily run) |
| Raw preservation and run metadata | 4 |
| Spark processing and quality checks | 5 |
| A repeated run does not duplicate | 6 (upsert by complaint id), 7 (rerun) |
| MongoDB collections, indexes, one aggregation | 6 |
| Dashboard answers two pre-declared questions | 9 (Q1, Q4), 10 (Q6, Q7, Q8) |
| Two limitations and one next improvement | 12 |

## If something goes wrong on stage

| Problem | What to do |
|---|---|
| The projector shows only part of the slide | Press `F` (full screen). Still cut: zoom out the browser (`Ctrl` + `-`) once. The scenes are designed for 1366 × 768. |
| A key press does nothing | Click once on the slide (the page may not have focus), then press again. The `‹` `›` buttons in the bottom bar do the same. |
| You pressed one key too many | `←` goes back one step. `Home` = first scene, `End` = last scene. |
| The animations distract or the laptop is slow | Press the "Pause motion" button in the top bar. Everything stays readable. |
| Dark room, slide too bright | Press `T` for the dark theme. |
| Time is running out | The clock in the top bar turns orange when you are more than 5 s behind the plan for the current scene. Shorten **section 9** (Malak): drop the two "Why …?" questions and their answers and say only "We analyse May 2017 to September 2026: just over one million complaints" (saves about 12 s). Shorten **section 6** (Zahraa): drop the two sentences about the seven indexes (saves about 9 s). One cut per speaker keeps your speaking time almost equal. Never skip a scene: press `→` and say its headline in one sentence. |
| A professor interrupts with a question | Answer in one or two sentences from the NOTES, then: "We come back to this at the end." Continue where you stopped. |

## Optional live moment after the talk, or during questions

Only if the stack is already running (start it before class: `docker compose up -d`, then run the daily batch once so
the live run finds "nothing new").

| Show | Command or address |
|---|---|
| All services healthy | `docker compose ps` |
| The daily run, live ("nothing new" path, about 10 s) | `docker compose exec -T pipeline python -m ingestion.scheduler --once` |
| The dashboard | <http://localhost:8502> on the team laptop (8501 on a default setup) |
| The MinIO console (raw, curated, quarantine, state) | <http://localhost:9001> (login from `.env`) |

If the run starts downloading (CFPB published a new file), do not press Ctrl+C: it is the "new file" path and the
dashboard keeps showing the previous tables until the new ones are swapped in.

# tests/

**Purpose:** automated tests. Two suites, each in the container that has its libraries:

```bash
# 1. Pipeline suite (ingestion, Spark, MongoDB, Explorer logic) in the pipeline container
make test                                                     # all tests
docker compose exec -T pipeline pytest -v tests               # same, without make
docker compose exec -T pipeline pytest -q tests/test_ingestion_scheduler.py   # one file

# 2. Dashboard suite (Streamlit pages) in the dashboard container
make test-dashboard
docker compose exec -T dashboard pytest -v tests/test_dashboard_logic.py tests/test_dashboard_pages.py
```

The pipeline image has no Streamlit, so `test_dashboard_pages.py` is skipped there; the
dashboard image has no Spark or MinIO client, so only the two `test_dashboard_*.py` files are
run there (`./tests` is mounted into the dashboard container for this). Defects found by the
tests, the quality-gate test output and the mobile-width check: `docs/test_evidence.md`.

The tests never touch the real data: MongoDB tests use their own databases (`cfpb_test`,
`cfpb_test_sub_issues`, `cfpb_test_states`, `cfpb_test_responses`, `cfpb_test_volume`,
`cfpb_test_dashboard`, dropped at the end) and the end-to-end test uses its own bucket `cfpb-e2e-test`.
`conftest.py` points the `cube` aggregate builder at a prefix that never exists, so no test
loads the real monthly cube.

| File | Test functions | Needs | What it checks |
|---|---|---|---|
| `test_smoke.py` | 7 | MinIO, MongoDB, Spark | MinIO reachable, bucket `cfpb` and its 5 prefixes, upload/list round trip; MongoDB reachable (7.x); Spark reads `sample/sample.csv` with the explicit schema |
| `test_ingestion_api.py` | 11 | nothing (fake HTTP + `FakeMinio`) | API collector: paging, raw pages saved unchanged, retries/backoff, HTTP 403 → blocked, high-water mark only after success, run-log fields of brief 5.2 (endpoint, parameters, window, pagination state, retries, page SHA-256, result, next mark) also for a blocked run |
| `test_ingestion_historical.py` | 28 | nothing (fake HTTP + `FakeMinio`) | Historical load / snapshot: HEAD and conditional-GET "nothing new" check, download retries and Range resume, SHA-256 dedupe, retention (whole snapshot with its companions), same-day second file (own name, newest upload wins), local inbox, scan, extracted `.csv.gz` + `manifest.json`, `--backfill-manifest`, run logs (HTTP statuses, result, next mark) and high-water mark, `raw_manifest` rows of a real load |
| `test_ingestion_scheduler.py` | 20 | nothing (steps replaced by fakes, `FakeMinio`) | Step order, stop at first failure, exit codes 3 (blocked, acquisition only) and 4 (quality gate), streamed step output, snapshot fallback when collect is blocked, heavy steps skipped when nothing is new, pending flag after a failed day, `--force`, next run time |
| `test_processing_job_helpers.py` | 8 | nothing (no JVM started, `FakeMinio`) | Spark job helpers: newest snapshot choice, clean-up of old staging folders, `--sample` guard, exit code 4, gate message, cube path under the output base |
| `test_processing_transform.py` | 17 | Spark | Transformations, each validation rule, dedupe, curated columns, derived `year_month` / `processing_lag_days`, monthly cube measures, reading CSV and API pages, quality report (lag summary, cube reconciliation) |
| `test_end_to_end.py` | 3 | Spark (+ MinIO for the last test) | sample → ZIP → historical_load → raw → spark_job → curated / cube / quality, locally and through MinIO + S3A; **quality gate on bad data**: 10 % rows with an invalid state → exit code 4, curated layer and cube unchanged |
| `test_database_indexes.py` | 6 | MongoDB | Indexes and the `$jsonSchema` validator on `complaints` (incl. the derived fields; old documents without them stay valid) |
| `test_database_load.py` | 7 | MongoDB, Spark | Loading the dev sample: document shape, idempotent upserts, `load_runs`; sync deletes complaints that left the curated layer, the safety limit blocks a large delete, a sample load never deletes |
| `test_database_sub_issues.py` | 10 | MongoDB | Q1–Q3 queries, overview, `build_aggregates`, quality-report copy, `raw_manifest` builder (with `FakeMinio`), builders skipped when MinIO is down |
| `test_database_states.py` | 6 | MongoDB | Analysis window (R2/R3), population file, Q4–Q5 queries and state aggregates |
| `test_database_responses.py` | 5 | MongoDB | Q6–Q8 queries and response aggregates |
| `test_database_volume_channel_lag.py` | 15 | MongoDB (+ Spark for the last test) | Common measures M11–M15: monthly / yearly volume with MoM and YoY change and partial years, channel shares with nulls apart, processing lag (also for documents without the derived fields), R5; aggregates; `cube` builder (index, `in_window`, swap, skipped without cube or MinIO, failed read keeps the old collection, Spark Parquet reader) |
| `test_dashboard_logic.py` | 22 | nothing (pandas) | Explorer filters and measures on a hand-made cube: empty selection = all, reversed / unknown month → message, category without rows → zeros and empty charts, "(not recorded)" selects the null group, KPIs by hand, relief rate identical to `summarize_responses`, R5, gaps filled by month, nulls reported apart, per 100,000, notes for months outside the window |
| `test_dashboard_pages.py` | 32 | MongoDB, Streamlit (dashboard container) | Every page (Home, Explorer, the five analysis pages) run with `streamlit.testing` on a synthetic data set, on an empty database and with MongoDB unreachable: no exception, friendly message; Explorer defaults equal the aggregates; empty selection, reversed range, category with no rows, "(not recorded)", months after the window, reset button; Project scope page: honest list and tiles equal the JSON counts, works with MongoDB down, group/status filters |
| `test_brief_coverage.py` | 4 | nothing | `docs/brief_coverage.md` is exactly what `dashboard/brief_coverage.py` generates from `dashboard/brief_coverage.json` (one source, no drift); only known groups and statuses; every "done differently / not done" row explains why; the known gaps stay listed |
| `conftest.py` | – | – | Makes the repo root importable; one shared local SparkSession |
| `fakes.py` | – | – | `FakeMinio`: in-memory stand-in for the MinIO client (objects, metadata, size, last modified) |
| `sample/sample.csv` | – | – | 5,000-row development sample (`Debt collection` only). Real CFPB rows (newest 5,000, bulk file of 2026-11-21) – see `docs/data_dictionary.md` |

`make test-unit` only leaves out `test_smoke.py`. Most of the other files still need MongoDB
or MinIO (column "Needs"), so run it with the stack up. Only the three `test_ingestion_*.py`
files and `test_processing_job_helpers.py` run without any service.

`sample/*.csv` is the **only** CSV allowed in git.

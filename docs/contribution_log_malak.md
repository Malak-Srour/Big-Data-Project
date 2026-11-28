# Contribution log – Malak

Roles: Data acquisition lead + Data engineering lead
(historical download, API collector, scheduling, run logs, MinIO raw layer, Spark job,
deduplication, data quality, quarantine).

| Date | Task | Files / PR | Hours | Notes |
|---|---|---|---|---|
| 2026-11-20 | Initial project setup (shared) | whole repo | | Structure, Docker Compose, smoke tests |
| 2026-11-20 | Work plans for both members | `docs/work_plan_*.md` | | Task split, data contract (§4), GitHub rules |
| 2026-11-21 | M2/M5/M6 Ingestion: historical load, API collector, scheduler | `ingestion/`, `tests/test_ingestion_*.py` | | Raw layer in MinIO, high-water mark, run logs; 17 unit tests pass |
| 2026-11-21 | M1 Real development sample | `tests/sample/sample.csv` | | Found CFPB now exports 15 columns (not 18); schema adapted, 3 retired columns kept as null |
| 2026-11-21 | M3/M4 Spark job (written, run pending) | `processing/`, `tests/test_processing_transform.py`, `tests/test_end_to_end.py` | | Cleaning, validation + quarantine, dedup, quality gate, S3A to MinIO |
| 2026-11-21 | M6 Scheduler container + Makefile targets | `docker-compose.yml`, `Makefile` | | Daily batch at 02:00 UTC |
| 2026-11-22 | M0 Stack verified on my PC; Docker build made resilient to slow networks | `Dockerfile`, `dashboard/Dockerfile` | | BuildKit cache mounts for pip and jars; all 46 tests pass in the container |
| 2026-11-22 | M2 First real historical load | MinIO `raw/historical/` | | 1,243,359 Debt collection rows, newest 2026-11-20 (200 s) |
| 2026-11-22 | M4 First real Spark run | MinIO `curated/`, `quarantine/`, `quality/` | | 1,241,453 curated rows (2013-07-10 to 2026-11-20); 1,906 quarantined (0.15%: 1,754 sent before received, 152 unknown state); 0 duplicates; gate passed (725 s) |
| 2026-11-22 | M7 First end-to-end run with Zahraa's loader | MinIO `curated/` → MongoDB `complaints` | | Merged main (Z1–Z3) into my branch, 58 tests pass; 1,241,453 rows loaded, 0 rejected, counts match curated exactly (1,125 s) |
| 2026-11-27 | M5 Live API test | `ingestion/api_collector.py` | | CFPB API answers HTTP 403 to the collector (honest User-Agent); failure recorded in a run log, no workaround used. Fallback to the daily ZIP planned |
| 2026-11-28 | Analysis split agreed: Malak owns sections B (states, Q4-Q5) and C (responses, Q6-Q8) end to end | `database/queries.py` | | Shared helpers (analysis window R2/R3, R5, R6) + one aggregates builder per section so both of us work in parallel |
| 2026-11-28 | Q4/Q5 state queries + `agg_state`, `agg_state_issue_mix`; aggregate step in the scheduler | `database/queries.py`, `database/aggregates.py`, `database/reference/state_population.json`, `ingestion/scheduler.py`, `tests/test_database_states.py` | | Census 2020 resident population (50 states + DC). Real run: window 2017-05-01 to 2026-09-30, 62 state codes, 404 state x issue rows (59 s); 64 tests pass |
| 2026-11-28 | Q6/Q7/Q8 response queries + `agg_response`, `agg_timely`, `agg_response_by_issue` | `database/queries.py`, `database/aggregates.py`, `tests/test_database_responses.py` | | "In progress" kept out of the shares (M8). Real run: 1,063,103 final responses, relief 21.0 %, timely 96.9 %; 5 new tests, 69 pass |
| | | | | |

# Contribution log – Zahraa

Roles: Database lead + Analytics lead + Visualisation and delivery lead
(MongoDB schema, loading, indexes, queries, analysis notebook, Streamlit dashboard,
README and documentation).

| Date | Task | Files / PR | Hours | Notes |
|---|---|---|---|---|
| 2026-11-20 | Initial project setup (shared) | whole repo | | Structure, Docker Compose, smoke tests |
| 2026-11-21 | Z0: stack running locally | `.env` (not committed) | | Built all images, 11/11 smoke tests pass, dashboard shows MongoDB connected; confirmed Malak's M0 setup works |
| 2026-11-21 | Z1: analytical questions and metric definitions | `docs/questions.md`, `docs/metrics.md` – branch `zahraa/questions-metrics` | | Q1–Q8 with metrics M1–M10, common rules (window May 2017 → M−2, nulls, "In progress" excluded, min. 100 complaints), fairness rewording |
| 2026-11-21 | Z2: MongoDB indexes and schema validator | `database/load_mongo.py`, `tests/test_database_indexes.py`, `docs/architecture.md` – branch `zahraa/mongo-indexes` | | 6 indexes on `complaints` (each mapped to Q1–Q8) + `load_runs` index, `$jsonSchema` validator, idempotent; 8 tests pass (36/36 overall) |
| 2026-11-21 | Z3: MongoDB loader working on the sample | `database/load_mongo.py`, `tests/test_database_load.py` – branch `zahraa/mongo-loader` | | Spark reads sample → contract shape (nulls, boolean `timely`, `tags` array) → batched upserts (`_id` = complaint_id) → `load_runs` record; `--source sample\|curated`; idempotent (2nd run: 0 inserted); 4 tests pass (40/40 overall) |
| 2026-11-21 | Z3: loader adapted to merged main (15-column CSV, curated layer) | `database/load_mongo.py`, `tests/test_database_load.py` | | Reuses the Spark job's cleaning for the sample, reads curated Parquet from MinIO (default source, as called by the daily scheduler), drops the 3 retired always-null columns, uses shared test Spark session; 57 tests pass |

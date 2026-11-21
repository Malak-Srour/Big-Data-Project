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
| | | | | |

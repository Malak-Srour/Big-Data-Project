# tests/

**Purpose:** automated tests, run inside the pipeline container with `make test`.
**Owner:** both (integration and testing)

| File | What it checks |
|---|---|
| `test_smoke.py` | MinIO reachable + bucket `cfpb` and its 5 prefixes exist + upload/list round trip; MongoDB reachable (7.x); Spark local session reads `sample/sample.csv` with the explicit schema |
| `conftest.py` | Makes the repo root importable |
| `sample/sample.csv` | 5,000-row development sample (`Debt collection` only). Real CFPB rows (newest 5,000, bulk file of 2026-11-21) – see `docs/data_dictionary.md` |

`sample/*.csv` is the **only** CSV allowed in git. Pipeline unit tests (validation rules,
deduplication, loaders) will be added next to the smoke tests.

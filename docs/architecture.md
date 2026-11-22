# Architecture

```mermaid
flowchart LR
    subgraph Sources
        ZIP[CFPB bulk CSV ZIP<br/>full history]
        API[CFPB CCDB API<br/>incremental]
    end
    subgraph pipeline[pipeline container: Python 3.11 + Java 17 + PySpark 3.5]
        HL[historical_load.py]
        AC[api_collector.py<br/>scheduled, high-water mark]
        SJ[spark_job.py<br/>filter, clean, validate, dedupe]
        LM[load_mongo.py<br/>upsert, indexes, aggregates]
    end
    subgraph MinIO[MinIO bucket cfpb]
        RAW[(raw/)]
        CUR[(curated/)]
        QUA[(quarantine/)]
        QLT[(quality/)]
        ST[(state/<br/>high-water marks, run logs)]
    end
    MDB[(MongoDB 7<br/>serving)]
    DASH[Streamlit dashboard :8501]
    NB[analysis.ipynb]

    ZIP --> HL --> RAW
    API --> AC --> RAW
    AC <--> ST
    RAW --> SJ
    SJ --> CUR
    SJ --> QUA
    SJ --> QLT
    CUR --> LM --> MDB
    MDB --> DASH
    MDB --> NB
```

## Layers

| Layer | Location | Format | Content |
|---|---|---|---|
| Raw | `cfpb/raw/` | ZIP / CSV / JSON as received | Immutable source copies, partitioned by ingest date |
| Curated | `cfpb/curated/` | Parquet | Debt collection only, typed, cleaned, deduplicated |
| Quarantine | `cfpb/quarantine/` | Parquet | Rejected rows + reason |
| Quality | `cfpb/quality/` | JSON | Per-run data-quality report |
| State | `cfpb/state/` | JSON | High-water mark, run logs |
| Serving | MongoDB `cfpb` | Documents | `complaints` + pre-aggregated collections |

## Serving layer (MongoDB)

Database `cfpb`. Set up by `database/load_mongo.py` → `create_indexes(db)`, which is
idempotent (safe to run on every load).

| Collection | Content | Read by |
|---|---|---|
| `complaints` | One document per complaint, `_id` = `complaint_id` (narrative not loaded) | Notebook, dashboard drill-downs |
| `agg_sub_issue_monthly`, `agg_state`, `agg_company_response` | Pre-aggregated counts, rebuilt after each load | Dashboard (fast) |
| `load_runs` | One document per load: run id, times, row counts | Dashboard "data last loaded at …" |

**Indexes on `complaints`**: one per access pattern of the questions in
[`questions.md`](questions.md). Compound indexes put the equality field first and
`date_received` last, because every query filters the analysis window as a date range.

| Index | Supports |
|---|---|
| `_id` (automatic, unique) | Idempotent upserts on `complaint_id` |
| `date_received` | Analysis window for all questions; monthly trends (Q2, Q7) |
| `state, date_received` | State counts, issue mix and timeliness by state (Q4, Q5, Q7); dashboard state filter |
| `issue, sub_issue, date_received` | Issue / sub-issue breakdowns (Q1, Q2, Q5, Q8); also serves queries on `issue` alone |
| `sub_product, date_received` | Issue mix by type of debt (Q3); dashboard sub-product filter |
| `company_response, date_received` | Response categories, relief rate (Q6, Q8) |
| `company` | Dashboard drill-down only (no company ranking) |

`load_runs` has an index on `finished_at` (descending) to find the latest load.

**Schema validator**: a `$jsonSchema` validator on `complaints` rejects documents that break
the data contract: `_id`, `date_received` and `product` are required; `product` must be
"Debt collection"; `state` must be a 2-letter upper-case code; `timely` must be a boolean;
dates must be real dates. Empty values are allowed as `null`.

## Design decisions

- **Batch + scheduled incremental only**: no streaming, ML or NLP (course scope).
- **Spark local mode**: the debt collection subset fits on one machine; no cluster to operate.
- **Explicit schema**: reproducible types; malformed rows are detected, not silently cast.
- **Idempotency**: raw objects keyed by ingest date / run id; curated dedupe and Mongo upserts on Complaint ID.
- **MinIO image**: MinIO Inc. stopped publishing community Docker images and binaries in 2025
  (`minio/minio` and `minio/mc` can no longer be pulled). We use `pgsty/minio` / `pgsty/mc`,
  the Pigsty project's maintained build of the same open-source code, pinned by release tag.

> TODO: add a sequence diagram for the incremental run, and failure/retry behaviour.

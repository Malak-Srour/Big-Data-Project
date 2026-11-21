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

## Design decisions

- **Batch + scheduled incremental only**: no streaming, ML or NLP (course scope).
- **Spark local mode**: the debt collection subset fits on one machine; no cluster to operate.
- **Explicit schema**: reproducible types; malformed rows are detected, not silently cast.
- **Idempotency**: raw objects keyed by ingest date / run id; curated dedupe and Mongo upserts on Complaint ID.
- **MinIO image**: MinIO Inc. stopped publishing community Docker images and binaries in 2025
  (`minio/minio` and `minio/mc` can no longer be pulled). We use `pgsty/minio` / `pgsty/mc`,
  the Pigsty project's maintained build of the same open-source code, pinned by release tag.

> TODO: add a sequence diagram for the incremental run, and failure/retry behaviour.

# Data dictionary

Source: [CFPB field reference](https://cfpb.github.io/api/ccdb/fields.html) and the header of
`complaints.csv.zip`. Spark schema: `processing/schema.py` (`RAW_SCHEMA`, `COLUMN_RENAMES`).

| # | CSV column (raw) | Curated / Mongo name | Spark type | Notes |
|---|---|---|---|---|
| 1 | Date received | `date_received` | date | Date the CFPB received the complaint |
| 2 | Product | `product` | string | Filter: `Debt collection` |
| 3 | Sub-product | `sub_product` | string | Type of debt (medical, credit card, "I do not know", …) |
| 4 | Issue | `issue` | string | Values depend on product |
| 5 | Sub-issue | `sub_issue` | string | Core of Option 4; not every issue has sub-issues |
| 6 | Company public response | `company_public_response` | string | Optional, from a fixed list |
| 7 | Company | `company` | string | Company the complaint is about |
| 8 | State | `state` | string | Consumer's mailing state (2-letter, incl. territories) |
| 9 | ZIP code | `zip_code` | string | 5-digit, or 3-digit masked (`770XX`) for small areas; keep as string |
| 10 | Tags | `tags` | string → array | `Older American`, `Servicemember`, or both |
| 11 | Submitted via | `submitted_via` | string | Web, Referral, Phone, … |
| 12 | Date sent to company | `date_sent_to_company` | date | Should be ≥ Date received (quality rule) |
| 13 | Company response to consumer | `company_response` | string | Core of Option 4 |
| 14 | Timely response? | `timely` | string → bool | Yes / No |
| 15 | Complaint ID | `complaint_id` | long | Unique key; used for deduplication and as Mongo `_id` |

### Retired columns (always null)

The bulk CSV downloaded on **2026-11-21 has 15 columns**. Three columns from older versions
of the file are no longer exported. To keep the contract stable, they stay in the curated
layer as **always-null** columns; don't build questions or charts on them. They are
**not loaded into MongoDB** (`database/load_mongo.py`, `NOT_LOADED`).

| Old CSV column | Curated name | Was |
|---|---|---|
| Consumer complaint narrative | `complaint_what_happened` | Narrative text (only with consent); not analysed anyway (no NLP) |
| Consumer consent provided? | `consumer_consent_provided` | Whether the narrative could be published |
| Consumer disputed? | `consumer_disputed` | Discontinued in 2017; mostly `N/A` |

The Spark reader checks the header names (`enforceSchema=false`), so another layout change
makes the job fail with a clear error instead of shifting columns silently.

### Extra columns in the curated layer and MongoDB

| Curated column | In MongoDB | Meaning |
|---|---|---|
| `_source` | `_meta.source` | `historical` (bulk file), `api` (API page) or `sample` (dev sample load) |
| `_run_id` | `_meta.spark_run_id` | Run that produced the raw input (snapshot run id or API run id) |
| `_ingested_at` | `_meta.ingested_at` | When the raw input was ingested; used by the dedupe (latest wins) |
| `year_month` | `year_month` | Derived by Spark: `"YYYY-MM"` of `date_received` (monthly charts, the monthly cube) |
| `processing_lag_days` | `processing_lag_days` | Derived by Spark: whole days from `date_received` to `date_sent_to_company` (`datediff`). This is the **CFPB routing lag** (how long until the complaint was sent to the company), **not** the time the company took to resolve it. Null when the sent date is missing; never negative (rows sent before they were received are quarantined) |
| `year`, `month` | not stored | Parquet partition folders `year=YYYY/month=M/` |
| – | `_id` | = `complaint_id` (stored as a 64-bit integer) |
| – | `_meta.load_run_id`, `_meta.loaded_at` | The MongoDB load that last wrote the complaint (collection `load_runs`). After a complete curated load, complaints with an older `load_run_id` are no longer in the curated layer and are deleted (sync, `database/README.md`) |

### Monthly cube (`cfpb/aggregates/monthly_cube/`)

Written by the Spark job after the quality gate passed (`processing/transform.py::monthly_cube`),
one Parquet file, replaced as a whole on every run. One row per combination of the
dimensions `year_month`, `state`, `issue`, `sub_product`, `submitted_via` (a null value is
its own group). All measures add up, so any filter can sum them again:

| Column | Meaning |
|---|---|
| `complaints` | Curated complaints in the group (the sum over the cube = curated rows, checked in the quality report) |
| `timely_yes`, `timely_known` | `timely = true`; `timely` not null (M10 numerator / denominator) |
| `resp_explanation`, `resp_non_monetary_relief`, `resp_monetary_relief`, `resp_untimely`, `resp_in_progress` | Complaints per `company_response` category |
| `resp_other`, `resp_none` | Any other response value (older categories); no response (null). The `resp_*` columns of a row add up to `complaints` |
| `lag_sum`, `lag_n` | Sum and count of `processing_lag_days` (nulls left out): mean lag = `lag_sum / lag_n` |

In MongoDB the cube is the collection `agg_cube_monthly` (built by `database/aggregates.py`,
builder `cube`): the same columns plus `in_window` (the month lies inside the analysis
window, metrics.md R2/R3), `window_start`, `window_end`, `built_at`; index on `year_month`.

Dates are stored in MongoDB as datetimes at midnight UTC (MongoDB has no plain date type).
Reference data for M6: `database/reference/state_population.json` (US Census 2020 resident
population, 50 states + DC).

## Development sample (`tests/sample/sample.csv`)

**Status: REAL CFPB data.** The first 5,000 `Debt collection` rows of the bulk file downloaded
on 2026-11-21, built by `ingestion/make_sample.py`. The file is ordered newest first, so the
sample covers complaints received **2023-06-23 to 2026-11-20** only. Use it to build and test,
**not for conclusions**: analytical results must come from the full curated dataset.

```bash
make sample                                # streams from the CFPB URL
make sample ZIP=data/complaints.csv.zip    # or from a manually downloaded copy
```

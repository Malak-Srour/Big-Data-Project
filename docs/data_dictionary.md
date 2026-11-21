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
layer as **always-null** columns; don't build questions or charts on them.

| Old CSV column | Curated name | Was |
|---|---|---|
| Consumer complaint narrative | `complaint_what_happened` | Narrative text (only with consent); not analysed anyway (no NLP) |
| Consumer consent provided? | `consumer_consent_provided` | Whether the narrative could be published |
| Consumer disputed? | `consumer_disputed` | Discontinued in 2017; mostly `N/A` |

The Spark reader checks the header names (`enforceSchema=false`), so another layout change
makes the job fail with a clear error instead of shifting columns silently.

## Development sample (`tests/sample/sample.csv`)

**Status: REAL CFPB data.** The first 5,000 `Debt collection` rows of the bulk file downloaded
on 2026-11-21, built by `ingestion/make_sample.py`. The file is ordered newest first, so the
sample covers complaints received **2023-06-23 to 2026-11-20** only. Use it to build and test,
**not for conclusions**: analytical results must come from the full curated dataset.

```bash
make sample                                # streams from the CFPB URL
make sample ZIP=data/complaints.csv.zip    # or from a manually downloaded copy
```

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
| 6 | Consumer complaint narrative | `complaint_what_happened` | string | Only with consumer consent; not analysed (no NLP) |
| 7 | Company public response | `company_public_response` | string | Optional, from a fixed list |
| 8 | Company | `company` | string | Company the complaint is about |
| 9 | State | `state` | string | Consumer's mailing state (2-letter, incl. territories) |
| 10 | ZIP code | `zip_code` | string | 5-digit, or 3-digit masked (`770XX`) for small areas; keep as string |
| 11 | Tags | `tags` | string | `Older American`, `Servicemember`, or both |
| 12 | Consumer consent provided? | `consumer_consent_provided` | string | Governs narrative publication |
| 13 | Submitted via | `submitted_via` | string | Web, Referral, Phone, … |
| 14 | Date sent to company | `date_sent_to_company` | date | Should be ≥ Date received (quality rule) |
| 15 | Company response to consumer | `company_response` | string | Core of Option 4 |
| 16 | Timely response? | `timely` | string → bool | Yes / No |
| 17 | Consumer disputed? | `consumer_disputed` | string | Discontinued in 2017; mostly `N/A` |
| 18 | Complaint ID | `complaint_id` | long | Unique key; used for deduplication and as Mongo `_id` |

Columns 6, 12 and 17 appear in the bulk CSV but not in the API field-reference table.

## Development sample (`tests/sample/sample.csv`)

**Status: SYNTHETIC.** The real download (`files.consumerfinance.gov`) returned HTTP 403 in the
environment where the repository was set up, so the sample was produced by
`ingestion/make_synthetic_sample.py`: exact CFPB columns and category vocabulary, but
**fictitious company names**, placeholder narratives and invented frequencies.
Never use it for conclusions. Replace it with real data as soon as possible:

```bash
make sample                                # streams from the CFPB URL
make sample ZIP=data/complaints.csv.zip    # or from a manually downloaded copy
```

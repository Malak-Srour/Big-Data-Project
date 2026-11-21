# Metric definitions

**Status: DRAFT for review (Zahraa → Malak).** Questions: [`questions.md`](questions.md).
Column names follow the data contract (curated layer / MongoDB, `processing/schema.py` →
`COLUMN_RENAMES`). Every chart and table must state its **date range** and **denominator**.

## 1. Common rules (apply to every metric)

| Rule | Definition | Why |
|---|---|---|
| **R1 Population** | Published complaints with `product = "Debt collection"`, one row per `complaint_id` (deduplicated in the curated layer). | Base unit. |
| **R2 Window start** | `date_received >= 2017-05-01`. | The CFPB revised its debt collection issue/sub-issue categories on 24 April 2017. Older complaints use a different category list and cannot be compared. May 2017 is the first full month with the new list. |
| **R3 Window end** | `date_received <=` last day of month **M − 2**, where M is the month of the latest `date_received` in the loaded data. Example: data up to 15 Nov 2026 → window ends 30 Sep 2026. | Companies have up to 60 days to give a final response, and complaints keep being published late, so the most recent months are incomplete and look artificially low. |
| **R4 Empty values** | Empty strings are `null` (done in the curated layer). Nulls are **excluded from the denominator** of a share and **reported separately** ("n complaints without a sub-issue"). | Shares stay comparable; nothing is hidden. |
| **R5 Small groups** | Shares for a group (state, sub-product, issue) are only shown when the group has **≥ 100 complaints** in the window; smaller groups are marked "too few complaints". | Avoids misleading percentages from tiny counts. |
| **R6 Limitations note** | Every chart/report section carries: *"Published complaints only; counts do not measure company quality, market share or the true prevalence of problems."* | Course requirement and fairness. |

## 2. Metrics

| ID | Metric | Numerator | Denominator | Filters / notes | Used by |
|---|---|---|---|---|---|
| **M1** | Issue share | complaints with `issue = X` | all complaints in the window (`issue` not null) | Report the number with null `issue` (expected ≈ 0). | Q1 |
| **M2** | Sub-issue share | complaints with `sub_issue = Y` | complaints with `sub_issue` not null | Some issues have no sub-issues: report "n complaints without a sub-issue". Also show sub-issue share *within its issue* (denominator = complaints with that `issue` and non-null `sub_issue`). | Q1 |
| **M3** | Monthly sub-issue count | complaints with `sub_issue = Y` per calendar month of `date_received` | – (counts) | Top 5 sub-issues = highest M2 over the whole window. Also plot as share of the month's total, so overall growth does not hide mix changes. | Q2 |
| **M4** | Issue share by sub-product | complaints with `sub_product = P` and `issue = X` | complaints with `sub_product = P` | Keep "I do not know" and "Other debt" as their own categories (they are large). R5 applies per sub-product. | Q3 |
| **M5** | Complaint count by state | complaints with `state = S` | – (counts) | Report the number with null `state`. Territories (PR, GU, VI, AS, MP) and military codes (AA, AE, AP) shown in counts. | Q4 |
| **M6** | Complaints per 100,000 residents | complaints with `state = S` | population(S) / 100,000 | Population: **US Census 2020 resident population**, 50 states + DC only (territories and military codes excluded from per-capita). Requires reference file `database/reference/state_population.json` (to be added, see §3). | Q4 |
| **M7** | Issue-mix difference (state vs nation) | M1 share of issue X in state S | M1 share of issue X nationally | Difference in **percentage points** (state share − national share). Show the issues with the largest absolute difference per state. R5 applies (states with < 100 complaints excluded). | Q5 |
| **M8** | Response category share | complaints with `company_response = R` | complaints with a **final** response, i.e. `company_response` not null and ≠ `"In progress"` | Categories in our window: Closed with explanation · Closed with non-monetary relief · Closed with monetary relief · Untimely response. **"In progress" is excluded** from the denominator and reported separately (count and %), because its outcome is not known yet. | Q6, Q8 |
| **M9** | Relief rate | complaints with `company_response` ∈ {Closed with monetary relief, Closed with non-monetary relief} | same denominator as M8 (final responses) | Monetary and non-monetary relief also reported separately. "Relief" is as reported by the company, not verified. | Q6, Q8 |
| **M10** | Timely response rate | complaints with `timely = true` | complaints with `timely` not null | Computed overall, by state (R5) and by month. | Q7 |

## 3. Open points (to agree with Malak)

1. **Curated layer (Malak):** confirm that empty strings become `null`, `timely` becomes a
   boolean, and `state` is upper-case 2 letters (contract §4.1). M2, M5 and M10 depend on it.
2. **Population reference table (Zahraa):** add `database/reference/state_population.json`
   (Census 2020 counts, 50 states + DC). JSON because `*.csv` is git-ignored. No new
   library needed. Without it, Q4 shows counts only.
3. **Window end (R3):** computed automatically from the loaded data, so the dashboard and
   the notebook always use the same cut-off. The exact dates are written in the report.

# Metric definitions

**Status: final.** Questions: [`questions.md`](questions.md).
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
| **M6** | Complaints per 100,000 residents | complaints with `state = S` | population(S) / 100,000 | Population: **US Census 2020 resident population**, 50 states + DC only (territories and military codes excluded from per-capita). Reference file: `database/reference/state_population.json` (see §3). | Q4 |
| **M7** | Issue-mix difference (state vs nation) | M1 share of issue X in state S | M1 share of issue X nationally | Difference in **percentage points** (state share − national share). Show the issues with the largest absolute difference per state. R5 applies (states with < 100 complaints excluded). | Q5 |
| **M8** | Response category share | complaints with `company_response = R` | complaints with a **final** response, i.e. `company_response` not null and ≠ `"In progress"` | Categories in our window: Closed with explanation · Closed with non-monetary relief · Closed with monetary relief · Untimely response. **"In progress" is excluded** from the denominator and reported separately (count and %), because its outcome is not known yet. | Q6, Q8 |
| **M9** | Relief rate | complaints with `company_response` ∈ {Closed with monetary relief, Closed with non-monetary relief} | same denominator as M8 (final responses) | Monetary and non-monetary relief also reported separately. "Relief" is as reported by the company, not verified. | Q6, Q8 |
| **M10** | Timely response rate | complaints with `timely = true` | complaints with `timely` not null | Computed overall, by state (R5) and by month. | Q7 |

### Common measures (brief section 9.1)

| ID | Metric | Numerator | Denominator | Filters / notes | Used by |
|---|---|---|---|---|---|
| **M11** | Monthly complaint volume, month-on-month and year-on-year change | complaints per calendar month of `date_received` | – (counts). Change: (month − compared month) / compared month | Every month of the window is listed (0 when empty). Month-on-month compares with the previous month, year-on-year with the same month one year earlier; the change is empty when the compared month is outside the window, and the % change is empty when the compared month has 0 complaints. | CM1 |
| **M12** | Yearly complaint volume | complaints per calendar year of `date_received` | – (counts) | `complete_year` = all 12 months inside the window. **2017 (from May) and the last year (to month M − 2) are partial:** compare them by `monthly_average`, not by their total. Year-on-year change only between two complete years. | CM1 |
| **M13** | Submission channel share | complaints with `submitted_via = C` | complaints with `submitted_via` not null | Overall and per year (R5 per year). Complaints without a channel are reported separately (R4). | CM2 |
| **M14** | Processing lag | days from `date_received` to `date_sent_to_company` (`processing_lag_days`, derived by Spark) | complaints with a sent date | Mean, median and 90th percentile (median and p90 approximate: MongoDB `$percentile`, Spark `percentile_approx`), maximum, share sent the same day / within 1 day / within 7 days. Complaints without a sent date are reported separately (R4). Never negative: "sent before received" rows are quarantined. | CM3 |
| **M15** | Processing lag by month | M14 per calendar month of `date_received` | complaints with a sent date in that month | R5 per month (< 100 complaints with a sent date: no statistics). | CM3 |

**Cautions for M11–M15** (shown with every chart that uses them):

- **Recent months are incomplete.** Complaints are published late and companies have up to
  60 days to respond, so the newest months look low. R3 already stops the window at month
  M − 2, but a drop at the very end of a series should still be read with care, and partial
  years (M12) must not be compared by their totals.
- **The processing lag is not resolution time.** M14 measures how long the CFPB took to send
  the complaint to the company (routing). It says nothing about how long the company took to
  respond or to resolve the problem; the data only has the `timely` flag for that (M10).
- **A change in the channel mix is not a change in consumer preference.** `submitted_via`
  records how the complaint reached the CFPB (web form, phone, referral from another agency,
  …). Shifts follow the CFPB's own intake and referral processes as much as consumer choice.

## 3. Dependencies

1. **Curated layer:** the metrics rely on the data contract (work plan §4.1): empty strings
   are `null`, `timely` is a boolean, and `state` is an upper-case 2-letter code. M2, M5 and
   M10 depend on it.
2. **Population reference table:** `database/reference/state_population.json`
   (Census 2020 counts, 50 states + DC). JSON because `*.csv` is git-ignored. No new
   library needed. Without it, Q4 shows counts only.
3. **Window end (R3):** computed automatically from the loaded data, so the dashboard and
   the notebook always use the same cut-off. The exact dates are written in the report.
4. **Derived fields (M11–M15):** `year_month` and `processing_lag_days` are derived by Spark
   in the curated layer. The queries compute the month and the lag from `date_received` /
   `date_sent_to_company` when a document was loaded before these fields existed, so the
   results do not depend on them.
5. **Monthly cube:** Spark also writes the additive measures per month, state, issue, type of
   debt and channel (`aggregates/monthly_cube/` in MinIO → MongoDB `agg_cube_monthly`), so
   M10, M11, M13 and the mean of M14 can be recomputed for any filter by summing:
   timely rate = Σ `timely_yes` / Σ `timely_known`, mean lag = Σ `lag_sum` / Σ `lag_n`.
   Medians and percentiles cannot be summed: they come only from the queries.

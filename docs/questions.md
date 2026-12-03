# Analytical questions – Option 4: Debt collection

Scope: CFPB Consumer Complaint Database, `product = "Debt collection"`, batch + scheduled
incremental ingestion. Each question maps to metrics in [`metrics.md`](metrics.md), a query
function in `database/queries.py`, an aggregate collection for the dashboard and one section
of `analytics/analysis.ipynb` (see [the table at the end](#where-each-question-is-answered)).

**Status: final.** This list is frozen; any change goes through a pull request approved by
both team members.

All questions use the common rules in `metrics.md` §1: analysis window, deduplication,
handling of empty values, and the limitations note.

## A. Sub-issue breakdown

| ID | Question | Metric | Columns used |
|---|---|---|---|
| **Q1** | Which issues and sub-issues account for the largest share of debt collection complaints? | M1, M2 | `issue`, `sub_issue` |
| **Q2** | How has the monthly volume of the top 5 sub-issues changed over the analysis window? | M3 | `sub_issue`, `date_received` |
| **Q3** | Does the issue mix differ by type of debt (e.g. medical vs credit card debt)? | M4 | `sub_product`, `issue` |

## B. Regional (state) variation

| ID | Question | Metric | Columns used |
|---|---|---|---|
| **Q4** | How do complaint volumes vary by state, in absolute counts and per 100,000 residents? | M5, M6 | `state` (+ population reference table) |
| **Q5** | In which states does the issue mix differ most from the national mix? | M7 | `state`, `issue` |

## C. Company response categories

| ID | Question | Metric | Columns used |
|---|---|---|---|
| **Q6** | How are debt collection complaints closed (explanation, non-monetary relief, monetary relief, untimely)? | M8, M9 | `company_response` |
| **Q7** | What share of complaints get a timely response, and does it vary by state and over time? | M10 | `timely`, `state`, `date_received` |
| **Q8** | How do response categories (especially relief) differ across issues? | M8, M9 by issue | `company_response`, `issue` |

## D. Common measures (brief section 9.1)

The brief asks every group for these measures in addition to its own questions. They do
not change Q1–Q8.

| ID | Measure | Metric | Columns used |
|---|---|---|---|
| **CM1** | How many complaints were received per month and per year, and how did that change month on month and year on year? | M11, M12 | `date_received` (`year_month`) |
| **CM2** | Through which channels do complaints reach the CFPB, and how did the mix change by year? | M13 | `submitted_via`, `date_received` |
| **CM3** | How long does the CFPB take to send a complaint to the company (processing lag), and did it change over time? | M14, M15 | `date_received`, `date_sent_to_company` (`processing_lag_days`) |

Cautions (metrics.md): the newest months are incomplete; the processing lag is routing time,
not resolution time; a change in the channel mix is not a change in consumer preference.

## Wording rules (fairness)

We describe **what consumers complained about and how complaints were closed**. We do not
claim anything about company quality or the true size of a problem. In particular:

- No "which company is the worst" question. Complaint counts per company reflect company
  size and market share, not behaviour. If company counts are shown (e.g. a drill-down in
  the dashboard), they are labelled "number of published complaints".
- "Relief" means what the company reported to the CFPB, not a verified outcome.
- States are compared per 100,000 residents (M6), not only by raw counts, which mostly
  reflect population.

### Questions the data cannot answer fairly, and the wording we use instead

| Unfair question | Why the data cannot answer it | Wording we use |
|---|---|---|
| "Which debt collectors are the worst?" | Counts grow with company size and market share; complaints are not verified. | Not asked. Company counts only as "number of published complaints". |
| "Which state has the biggest debt collection problem?" | Raw counts mostly reflect population; filing a complaint is voluntary. | Q4: complaint volume **per 100,000 residents**, described as complaint *rates*, not problem size. |
| "Do companies treat consumers fairly?" | We only see the response category the company reported, not what really happened. | Q6/Q8: "how complaints were **closed**, as reported by the company". |
| "Are complaints increasing?" (up to today) | The latest months are incomplete (late responses and publication). | Q2/Q7 stop at month M − 2 (metrics.md R3). |
| "How did the issue mix change since 2012?" | The CFPB changed the debt collection categories in April 2017. | Window starts May 2017 (metrics.md R2). |
| "How fast do companies resolve complaints?" | The data has no resolution date; `date_sent_to_company` is when the CFPB routed the complaint. | CM3: "processing lag: days until the CFPB sent the complaint to the company". |
| "Do consumers prefer the phone now?" | `submitted_via` follows the CFPB's intake and referral processes, not only consumer choice. | CM2: "channel through which complaints reached the CFPB". |

## Out of scope
Streaming, machine learning, NLP on narratives, causal claims about company behaviour,
the `consumer_disputed` field (discontinued by the CFPB in April 2017, so `N/A` for our window).

## Where each question is answered

Query functions: `database/queries.py`. Aggregate collections (MongoDB, built by
`database/aggregates.py`): read by the dashboard. Notebook: `analytics/analysis.ipynb`.

| ID | Query function | Aggregate collection | Dashboard page | Notebook section |
|---|---|---|---|---|
| Q1 | `top_sub_issues` | `agg_issue`, `agg_sub_issue` | Sub-issues (Q1–Q3) | 2 · Q1 |
| Q2 | `sub_issue_trend` (top 5 from `top_sub_issue_names`) | `agg_sub_issue_monthly` | Sub-issues (Q1–Q3) | 2 · Q2 |
| Q3 | `issue_mix_by_sub_product` | `agg_issue_by_sub_product` | Sub-issues (Q1–Q3) | 2 · Q3 |
| Q4 | `complaints_by_state` | `agg_state` | States (Q4–Q5) | 3 · Q4 |
| Q5 | `issue_mix_vs_national` | `agg_state_issue_mix` | States (Q4–Q5) | 3 · Q5 |
| Q6 | `response_categories` (national), `responses_by_state` | `agg_response` (`scope` = national / state) | Responses (Q6–Q8) | 4 · Q6 |
| Q7 | `timely_rate` (`by` = None / `"state"` / `"month"`) | `agg_timely` (field `by`) | Responses (Q6–Q8) | 4 · Q7 |
| Q8 | `response_by_issue` | `agg_response_by_issue` | Responses (Q6–Q8) | 4 · Q8 |
| CM1 | `monthly_volume`, `yearly_volume` | `agg_monthly`, `agg_yearly` | Volume, channel & lag | 5 · CM1 |
| CM2 | `complaints_by_channel`, `channel_trend` | `agg_channel`, `agg_channel_yearly` | Volume, channel & lag | 5 · CM2 |
| CM3 | `processing_lag`, `processing_lag_trend` | `agg_lag`, `agg_lag_monthly` | Volume, channel & lag | 5 · CM3 |
| filters | – (Spark monthly cube) | `agg_cube_monthly` | Explorer | 5 · cross-check |

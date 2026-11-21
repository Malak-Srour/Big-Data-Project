# Analytical questions – Option 4: Debt collection

Scope: CFPB Consumer Complaint Database, `product = "Debt collection"`, batch + scheduled
incremental ingestion. Each question maps to one metric in [`metrics.md`](metrics.md), one
function in `database/queries.py` and one section of `analytics/analysis.ipynb`.

**Status: DRAFT for review (Zahraa → Malak).** Once approved, this list is frozen; changes
need a new PR approved by both of us.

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

## Out of scope
Streaming, machine learning, NLP on narratives, causal claims about company behaviour,
the `consumer_disputed` field (discontinued by the CFPB in April 2017, so `N/A` for our window).

# Analytical questions – Option 4: Debt collection

Scope: CFPB Consumer Complaint Database, `Product = "Debt collection"`, batch + scheduled
incremental ingestion. Each question maps to a function in `database/queries.py` and a
section of `analytics/analysis.ipynb`. Metric definitions: see `metrics.md`.

## A. Sub-issue breakdown
- **Q1.** Which issues and sub-issues account for the largest share of debt collection complaints?
- **Q2.** How has the mix of the top sub-issues changed over time (monthly / yearly)?
- **Q3.** Does the sub-issue mix differ by sub-product (e.g. medical vs credit card debt)?

## B. Regional (state) variation
- **Q4.** How do complaint volumes vary by state – absolute counts and per 100,000 residents?
- **Q5.** Do the leading sub-issues differ between states / regions?

## C. Company response categories
- **Q6.** How are debt collection complaints closed (with explanation, non-monetary relief,
  monetary relief, untimely, in progress)?
- **Q7.** What share of responses are timely, and does that vary by state or over time?
- **Q8.** How do response categories differ across sub-issues?

## Out of scope
Streaming, machine learning, NLP on narratives, causal claims about company behaviour.

> TODO(Zahraa): confirm the final list with the team and freeze it before analysis.

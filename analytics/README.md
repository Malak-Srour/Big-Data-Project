# analytics/

**Purpose:** the analysis that answers the Option 4 questions (sub-issues, state variation,
company responses) with real numbers. It is the source of the findings used in the report.

| File | Status | What it does |
|---|---|---|
| `analysis.ipynb` | ✅ done | Answers Q1-Q8 and the common measures CM1-CM3 from the MongoDB serving layer, with tables, charts and written findings; committed **with** its outputs |

## What the notebook contains

0. **Setup**: MongoDB connection (`database/mongo_client.py`), the analysis window, and small
   helpers for tables, chart style (dashboard colours) and the limitations note.
1. **Data overview**: complaints loaded vs in the analysis window, date coverage, and why the
   window is May 2017 .. month M-2 (`docs/metrics.md` R2/R3).
2. **Sub-issues**: Q1 (issue and sub-issue shares), Q2 (monthly trend of the top 5 sub-issues,
   counts and share of the month), Q3 (issue mix by type of debt).
3. **States**: Q4 (counts and complaints per 100,000 residents), Q5 (issue mix vs national).
4. **Company responses**: Q6 (how complaints were closed, relief rate), Q7 (timely response
   rate overall / by month / by state), Q8 (relief rate by issue).
5. **Common measures** (brief 9.1, `docs/metrics.md` M11-M15): CM1 complaints per month and
   per year with month-on-month and year-on-year change (partial years compared by their
   monthly average), CM2 submission channel overall and by year, CM3 processing lag
   (summary, bands, trend by month; routing time, not resolution time), and a cross-check
   against `agg_monthly`, `agg_yearly`, `agg_channel`, `agg_lag` and the Spark monthly cube
   `agg_cube_monthly` (complaint count and mean lag must match).
6. **Data quality**: rows through the layers, quarantine reasons, null rates, the retired
   always-null columns, and a cross-check against the dashboard collections (`agg_*`).
7. **Conclusions and limitations**: one paragraph per question and common measure with the
   key numbers.

Every question and common measure has: the question, metric and denominator (markdown); a call to its function in
`database/queries.py` (no aggregation logic is re-implemented in the notebook); a table (top
rows); one matplotlib chart (two panels for some); and a "Finding" written **from the data in code**, so re-running
the notebook after a data refresh updates the numbers in the text.

Rules followed (see `docs/metrics.md` and the wording rules in `docs/questions.md`): every
table/chart states its date range and denominator; empty values are reported separately (R4);
groups with fewer than 100 complaints are marked "too few" (R5); the limitations note (R6)
accompanies every result; no claims about company quality, prevalence or causes.

## How to run it

The containers must be running and MongoDB loaded (`make pipeline`). From the repository root:

```bash
make notebook
# = docker compose exec -T pipeline jupyter execute analytics/analysis.ipynb --inplace --timeout=1800
```

This runs every cell inside the `pipeline` container and saves the outputs (tables and PNG
charts) into the notebook. It takes about 3-4 minutes (230 s on 2026-11-28 with sections 1-4
and 6; 177-233 s on 2026-12-03 with the new section 5; the queries read the ~1.06M
complaints of the analysis window).
Commit the executed notebook so the results can be read on GitHub without running it.

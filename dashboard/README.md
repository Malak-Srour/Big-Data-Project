# dashboard/

**Purpose:** Streamlit dashboard that presents the results from MongoDB.
**Role:** visualisation and delivery layer of the platform.

The pages read only the small pre-aggregated collections built by
`database/aggregates.py` (`agg_*`, `quality_reports`, `load_runs`, `raw_manifest`), never the
1.25M-row `complaints` collection. The Explorer reads the largest of them, `agg_cube_monthly`
(Spark's monthly cube, about 200,000 rows), once and keeps it in the cache for an hour. Every chart states its date range and denominator,
has a table view with a download-as-CSV button, and carries the limitations note
(`docs/metrics.md` R5/R6).

| File | Status | What it does |
|---|---|---|
| `app.py` | ✅ | Entry point + home page: MongoDB status (friendly message, no crash, if down), headline tiles from `agg_overview`, "data last updated", one key finding per section with a link, full limitations note. Registers the pages with `st.navigation`. |
| `pages/0_Explorer.py` | ✅ | Filters: month range (default = analysis window; warning for incomplete recent months, note for months before May 2017) + state, issue, type of debt, submission channel. Tiles (complaints, timely rate, relief rate, mean processing lag) with definitions; trend by month (count, timely rate or mean lag), issue mix, states (per 100,000 or counts), channel mix, response categories. Friendly messages for a reversed range or no matching complaints. |
| `explorer_logic.py` | ✅ | The Explorer's filter and measure logic in plain pandas (no Streamlit), summed from the cube; tested in `tests/test_dashboard_logic.py`. |
| `pages/5_Volume_channel_lag.py` | ✅ | CM1–CM3: complaints per month with month-on-month / year-on-year change, per year (partial years marked, monthly average), channel shares and their change by year, processing lag (median, mean, p90, bands, trend), each with its caution. |
| `common.py` | ✅ | Shared helpers: cached `load` of one collection (friendly stop if MongoDB is down), `require` (message if a collection is missing), captions (`page_header`, `limitations`, `small_group_note`, `last_updated` = MongoDB load time, aggregates build time and newest complaint date), chart builders (`hbar`, `lines`, `diverging`), `show` / `dataframe` / `table` / `download`, fixed colour palette. |
| `pages/1_Sub_issues.py` | ✅ | Q1–Q3: issue shares, top sub-issues (share of all / within its issue), monthly trend of the top 5 sub-issues (count or share of the month), issue mix by type of debt (one type or grid). |
| `pages/2_States.py` | ✅ | Q4–Q5: complaints per state (per 100,000 residents or counts), largest issue-mix gaps vs national, one state vs national (diverging bars). |
| `pages/3_Responses.py` | ✅ | Q6–Q8: tiles (relief, monetary relief, timely, in progress) nationally or per state, response category shares, timely rate by month and lowest/highest states, relief per issue (monetary vs non-monetary). |
| `pages/6_Project_scope.py` | ✅ | What the course brief required, what is done differently or not done (shown first), and what the team added: tiles per status, filters by group and status, search, the table + CSV. Reads `brief_coverage.json` (no database: works when MongoDB is down). |
| `brief_coverage.json`, `brief_coverage.py` | ✅ | The coverage table (one source) and the module that reads it and generates `docs/brief_coverage.md` (`python -m dashboard.brief_coverage`). |
| `pages/4_Data_quality.py` | ✅ | Latest Spark quality report: rows through the layers, quality gate (5% limit), quarantine reasons, empty values per column; history of quality reports and MongoDB loads; "Raw layer files" table from `raw_manifest` (message if it is not built yet). |
| `Dockerfile` | ✅ | Streamlit image (built from the repo root so it can import `database/`) |

Open <http://localhost:8501> (or the `DASHBOARD_PORT` set in `.env`) after `make up`.
Page scripts reload live (the folder is mounted). A change to `common.py` is picked up
after `docker compose restart dashboard`.

The image pins NumPy 2, so `pyarrow` works. As a safety net, charts and tables also work
when `pyarrow` cannot be imported (see `ARROW_OK` in `common.py`): the chart data is then
sent as JSON and tables as plain HTML.

Test every page without a browser:

```bash
docker compose exec -T dashboard python -c "from streamlit.testing.v1 import AppTest; [print(p, len(AppTest.from_file(p, default_timeout=120).run().exception)) for p in ['dashboard/app.py','dashboard/pages/1_Sub_issues.py','dashboard/pages/2_States.py','dashboard/pages/3_Responses.py','dashboard/pages/4_Data_quality.py','dashboard/pages/0_Explorer.py','dashboard/pages/5_Volume_channel_lag.py']]"
```

Each line printed is `<page> <number of exceptions>`; all should be `0`.

# Test evidence

What is tested, where, and what the tests found. Brief section 14 asks for tests at several
levels, dashboard tests (empty selection, invalid date range, missing category, database
unavailable, mobile width), at least one test that fails on purpose to show that the quality
gate catches a real problem, passing tests at the end, and a short record of defects found and
corrected. This page collects that evidence.

How to run the two suites (details in `tests/README.md`):

```bash
docker compose exec -T pipeline pytest -q tests        # make test            (pipeline image)
docker compose exec -T dashboard pytest -v tests/test_dashboard_logic.py tests/test_dashboard_pages.py
                                                       # make test-dashboard  (dashboard image)
```

## 1. Test levels and where each requirement is covered

| Level | What it checks | Files |
|---|---|---|
| Unit, no service | API collector, bulk snapshot, scheduler, Spark job helpers, Explorer filter logic; external systems replaced by fakes (`tests/fakes.py::FakeMinio`, fake HTTP) | `test_ingestion_api.py`, `test_ingestion_historical.py`, `test_ingestion_scheduler.py`, `test_processing_job_helpers.py`, `test_dashboard_logic.py` |
| Unit with Spark | Every transformation and validation rule, dedupe, derived fields, monthly cube, quality report | `test_processing_transform.py` |
| Integration with MongoDB / MinIO | Loader (idempotent upserts, sync, safety limit), indexes and schema validator, every query and aggregate (Q1–Q8, M11–M15), the cube builder | `test_database_*.py`, `test_smoke.py` |
| End to end | sample → ZIP → raw → Spark → curated / cube / quality report, locally and through MinIO; **quality gate on bad data** | `test_end_to_end.py` |
| Dashboard | Every Streamlit page run headless (`streamlit.testing.v1.AppTest`) with data, with an empty database and with MongoDB down; the Explorer driven like a user | `test_dashboard_pages.py` |
| Mobile width | Every page captured at 400 px and 1440 px with headless Edge and looked at | section 4 below |

Examples named in the brief:

| Brief example | Covered by |
|---|---|
| Pagination, retries, blocked API, high-water mark | `test_ingestion_api.py::test_paginates_and_stores_pages_unchanged`, `::test_retries_then_succeeds`, `::test_forbidden_fails_fast_and_keeps_mark`, `::test_advances_high_water_mark_on_success` |
| Raw data kept unchanged, re-run without duplicates | `test_ingestion_api.py::test_paginates_and_stores_pages_unchanged`, `test_database_load.py::test_load_is_idempotent` |
| Schema, validation rules, duplicates | `test_processing_transform.py::test_to_curated_matches_contract`, `::test_validate_rules`, `::test_deduplicate_keeps_latest_ingestion` |
| Derived fields (`year_month`, processing lag) | `test_processing_transform.py::test_to_curated_derives_year_month_and_lag`, `::test_lag_is_never_negative_after_validation` |
| Quality gate stops bad data (test that must fail on bad data) | `test_end_to_end.py::test_quality_gate_stops_bad_data` (section 2) |
| Serving layer: indexes, validator, queries | `test_database_indexes.py`, `test_database_sub_issues.py`, `test_database_states.py`, `test_database_responses.py`, `test_database_volume_channel_lag.py` |
| Dashboard: empty selection | `test_dashboard_logic.py::test_empty_selection_means_all_values`, `test_dashboard_pages.py::test_explorer_empty_selection_means_all` |
| Dashboard: invalid date range | `test_dashboard_logic.py::test_reversed_date_range_gives_a_message_not_an_exception`, `::test_unknown_or_missing_month_gives_a_message`, `test_dashboard_pages.py::test_explorer_reversed_date_range_shows_an_error_not_a_traceback` |
| Dashboard: missing category | `test_dashboard_logic.py::test_category_without_rows_gives_zero_rows_and_no_crash`, `::test_not_recorded_selects_the_null_group`, `test_dashboard_pages.py::test_explorer_category_with_no_rows_shows_a_message`, `::test_explorer_not_recorded_value_and_small_group` |
| Dashboard: database unavailable | `test_dashboard_pages.py::test_page_when_mongodb_is_down_shows_a_friendly_message` (all 7 pages) |
| Dashboard: no data yet | `test_dashboard_pages.py::test_page_with_empty_database_shows_a_message` (all 7 pages) |
| Dashboard numbers equal the serving layer | `test_dashboard_pages.py::test_explorer_default_filters_reproduce_the_aggregates`, `test_dashboard_logic.py::test_relief_rate_matches_the_responses_page_definition` |
| Mobile-width sanity check | section 4 |

## 2. The quality gate test: a test that fails on bad data

`tests/test_end_to_end.py::test_quality_gate_stops_bad_data` feeds the Spark job a copy of the
5,000-row sample in which 10 % of the rows get an invalid state code (the gate allows at most
5 % quarantined rows). The job **must fail**: exit code 4, a quality report with
`passed = false`, the bad rows in the quarantine, and the curated layer and the monthly cube left
exactly as they were. The test passes only if the gate stops the bad data.

What the job prints on that bad file (run on 2026-12-03 in the pipeline container, same helper
as the test, output folder under `/tmp`):

```text
bad rows: 500 of 5000 (10.0%)
[spark_job] inputs: {'historical': '/tmp/gate_demo/bad.csv'}
[spark_job] QUALITY GATE FAILED: 10.0% of rows quarantined (limit 5%); curated layer and cube left unchanged. See the quality report.
exit code: 4
```

The test itself (2026-12-03):

```text
tests/test_end_to_end.py::test_quality_gate_stops_bad_data PASSED        [100%]
1 passed in 65.14s
```

**The test fails when the gate is broken.** To show that the quality gate test detects a real
problem, it was run once with a gate loosened by mistake: a temporary pytest plugin (not in the
repository) added `--max-quarantine-share 0.5` to every `spark_job.main` call, so 10 % bad rows
were accepted. The test then failed, as it should:

```text
>       assert code == spark_job.EXIT_QUALITY_GATE == 4
E       assert 0 == 4
E        +  where 4 = spark_job.EXIT_QUALITY_GATE
tests/test_end_to_end.py:112: AssertionError
FAILED tests/test_end_to_end.py::test_quality_gate_stops_bad_data - assert 0 ...
1 failed in 117.58s
```

A second real failure during development is defect 1 below: the page test
`test_page_renders_with_data[states]` failed with `StreamlitInvalidMinMaxError` until the slider
was corrected.

The real data passes the same gate: the run of 2026-12-03 on the CFPB file of 2026-11-28
quarantined 1,908 of 1,248,220 rows (0.15 %: 1,754 sent before received, 154 unknown state), and
the monthly cube reconciles (206,708 rows, sum of complaints 1,246,312 = curated rows).

## 3. Defects found and corrected

Taken from the git history and the "Problems and solutions" section of the project guide. Only
problems that were really met are listed.

**Found while building the dashboard tests and the Explorer (this work):**

| # | Defect | How it was found | Correction (commit) |
|---|---|---|---|
| 1 | The States page crashed (`StreamlitInvalidMinMaxError: The min_value and max_value parameters are both set to 5`) when 5 or fewer states have population data; the Sub-issues page had the same slider problem with fewer than 5 sub-issues. Never seen on the real data (51 states) | **Failing test** `test_dashboard_pages.py::test_page_renders_with_data[states]` on the small synthetic data set | Shared `top_n_slider` shows all groups when there is nothing to choose (`1a7c289`) |
| 2 | On a 400 px phone screen, long bar labels (issue and sub-issue names) took the whole width and the bars were not visible (Sub-issues, Responses Q8, Explorer) | Mobile-width screenshot check (section 4) | Labels are wrapped over several lines (`wrap_label` in `dashboard/common.py`, `4b05390`) |
| 3 | The processing lag trend drew an empty chart (Altair: "cannot infer type from empty") when no month had 100 complaints with a sent date | Page tests run with `-W error::UserWarning` | Friendly message instead of an empty chart, typed tooltips (`fa9143a`) |
| 4 | `channel_trend` lost complaints without a channel: MongoDB groups a missing field and an explicit null apart, and one overwrote the other | Hand-made data in `test_database_volume_channel_lag.py` | Both groups are added up (`1932a53`) |
| 5 | Lag tile read "1 days" | Screenshot check | `5ae1834` |

**Found earlier (project guide, "Problems and solutions"):**

| # | Defect | How it was found | Correction (commit) |
|---|---|---|---|
| 6 | The CFPB CSV went from 18 to 15 columns; Spark maps columns by position, so values would have shifted silently | Building the real sample (2026-11-21) | Schema follows the new header, `enforceSchema=false` checks the header names (`7c81621`) |
| 7 | 81 complaints removed by the CFPB stayed in MongoDB | Comparing row counts across the layers | Loader sync with a 1 % safety limit (`bdbe44f`), tests `test_sync_removes_complaints_missing_from_curated`, `test_sync_safety_limit_blocks_large_delete` |
| 8 | `spark_job --sample` could overwrite the real curated layer with 5,000 sample rows | Review of a sample run | `--sample` without `--output-base` is refused (`f593ff5`) |
| 9 | A second file on the same day overwrote the first in the raw layer | Two uploads on one UTC day | Second file stored as `complaints-<sha8>.csv.zip` (`be9964a`) |
| 10 | After a failed Spark day, the next day's file was "unchanged", so MongoDB stayed behind | Scheduler review | Pending flag `state/pipeline_pending.json` (`183cf69`), tests `test_failed_process_keeps_pending_and_next_unchanged_run_catches_up` |
| 11 | "Blocked" and "quality gate failed" used the same exit code | Scheduler logs | Exit 3 = blocked, 4 = quality gate (`f593ff5`), test `test_exit_codes_3_and_4_mean_something_only_for_their_steps` |
| 12 | Every dashboard chart failed: pyarrow 26 needs NumPy 2 | Opening the dashboard | Dashboard image pins NumPy 2 + JSON fallback (`b846b62`) |
| 13 | MongoDB was marked "unhealthy" while working (mongosh needs about 12 s to start) | `docker compose ps` | Realistic healthcheck timeout (`7c73531`) |


## 4. Mobile-width check

Every page was captured with headless Microsoft Edge (Chrome DevTools Protocol) at **400 px**
(phone, mobile emulation) and **1440 px** (laptop), on the real data of 2026-12-03, and each
screenshot was looked at. The screenshots are not kept in the repository.

| Page | 400 px | 1440 px |
|---|---|---|
| Home | Tiles stack in one column, the Explorer box and the five finding boxes are readable, links work | Five tiles in a row, findings in two columns |
| Explorer | Filters stack (month boxes, reset button, four category boxes); tiles stack; every chart readable after the label fix; tables scroll sideways inside their box | Filters in two columns, four tiles in a row |
| Sub-issues | Issue and sub-issue bars readable after the label fix (before it the labels took the whole width and no bar was visible); line legend below the chart | Long labels wrap on two lines; bars use the full width |
| States | Bars and tables readable; the diverging chart's legend ("Below national") and long axis title are cut by a few characters at the right edge | Unchanged |
| Responses | Q6 and Q8 readable after the label fixes; the Q8 labels overlapped at first, corrected | Unchanged apart from the wrapped labels |
| Volume, channel and lag | All charts readable; change bars, partial years marked, channel legend below the chart | All sections fit the width |
| Data quality | Six tiles stack; quarantine and empty-value charts readable; tables scroll sideways | Unchanged |

Defects found by this check: 2 (labels hid the bars) and the Q8 label overlap; both corrected.
Still open (cosmetic): on a 400 px screen a few long axis titles and one legend are cut by a few
characters; the numbers are complete in the tooltips and in "Show as table".

## 5. Final result

Run on 2026-12-03, after the full real run (process, load, aggregate; scheduler exit 0):

| Suite | Command | Result |
|---|---|---|
| Pipeline | `docker compose exec -T pipeline pytest -q tests` | **180 passed, 1 skipped** (the skipped file is `test_dashboard_pages.py`: no Streamlit in that image), 4 min 15 s |
| Dashboard | `docker compose exec -T dashboard pytest -v tests/test_dashboard_logic.py tests/test_dashboard_pages.py` | **51 passed** (22 logic + 29 page tests) |
| Both, again on 2026-12-04 after the Project scope page and `test_brief_coverage.py` were added | the same two commands | Pipeline: **184 passed, 1 skipped** (4 min 28 s). Dashboard: **54 passed** (22 logic + 32 page tests) |

Spot checks of the Explorer against the serving layer on the real data (default filters =
analysis window 2017-05 to 2026-09): 1,063,945 complaints (= `agg_overview`), timely rate 96.9 %
and relief rate 21.0 % (= Responses page, same denominators: 1,063,599 final responses, 343 in
progress, 3 without a response), the 113 monthly counts equal `agg_monthly`, the channel shares
equal `agg_channel`. The cube holds 1,246,312 complaints in total (= curated rows).

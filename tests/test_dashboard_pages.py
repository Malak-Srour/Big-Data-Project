"""Dashboard tests: every Streamlit page run headless with streamlit.testing.v1.AppTest.

Brief section 14 asks for dashboard tests on an empty selection, an invalid date
range, a missing category and an unavailable database; the mobile-width check is a
screenshot check (docs/test_evidence.md). Each page is run
    * with data      : a test database filled with a small synthetic data set whose
                       dashboard collections are built by the same queries as the real ones,
    * with no data   : an empty database (friendly "not built yet" messages),
    * MongoDB down   : a port where nothing listens (friendly message, no traceback),
and the Explorer's filters are driven like a user would.

Needs Streamlit, so it runs in the dashboard container (skipped in the pipeline image):
    make test-dashboard
    docker compose exec -T dashboard pytest -v tests/test_dashboard_logic.py tests/test_dashboard_pages.py
"""

import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

st = pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest  # noqa: E402

from database import mongo_client, queries  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
APP = ROOT / "dashboard" / "app.py"
PAGES = {
    "home": APP,
    "explorer": ROOT / "dashboard" / "pages" / "0_Explorer.py",
    "sub_issues": ROOT / "dashboard" / "pages" / "1_Sub_issues.py",
    "states": ROOT / "dashboard" / "pages" / "2_States.py",
    "responses": ROOT / "dashboard" / "pages" / "3_Responses.py",
    "data_quality": ROOT / "dashboard" / "pages" / "4_Data_quality.py",
    "volume_channel_lag": ROOT / "dashboard" / "pages" / "5_Volume_channel_lag.py",
}
# Needs no database (reads dashboard/brief_coverage.json): tested apart, below.
SCOPE_PAGE = ROOT / "dashboard" / "pages" / "6_Project_scope.py"
TEST_DB = "cfpb_test_dashboard"
EMPTY_DB = "cfpb_test_dashboard_empty"
TIMEOUT = 60

# ---------------------------------------------------------------------------
# Synthetic data: 2,400 complaints from March 2017 to August 2024
# (newest in August 2024 -> analysis window 2017-05-01 .. 2024-06-30, R2/R3).
# Some rows lack a state, an issue, a channel or a sent date (R4), and the
# state WY only ever uses the Web channel ("missing category" test).
# ---------------------------------------------------------------------------
STATES = ["TX", "CA", "NY", "GA", "WY", None]
ISSUES = {"Attempts to collect debt not owed": ["Debt is not yours", "Debt was paid"],
          "Communication tactics": ["Frequent or repeated calls"],
          "Written notification about debt": ["Didn't receive enough information to verify debt"]}
DEBTS = ["Medical debt", "Credit card debt", "I do not know"]
CHANNELS = ["Web", "Web", "Web", "Phone", "Referral", None]
RESPONSES = ["Closed with explanation"] * 6 + [
    "Closed with non-monetary relief", "Closed with non-monetary relief",
    "Closed with monetary relief", "Untimely response", "In progress", None]


def synthetic_complaints(n: int = 2400) -> list[dict]:
    rnd = random.Random(7)
    first, last = datetime(2017, 3, 1), datetime(2024, 8, 20)
    span = (last - first).days
    docs = []
    for i in range(n):
        received = first + timedelta(days=rnd.randrange(span))
        if i == 0:
            received = last  # fixes the window end
        state = rnd.choice(STATES)
        issue = rnd.choice(list(ISSUES) + [None]) if i % 50 else None
        lag = None if i % 40 == 0 else rnd.choice([0, 0, 0, 0, 1, 2, 5, 12])
        docs.append({
            "complaint_id": str(100_000 + i),
            "date_received": received,
            "date_sent_to_company": None if lag is None else received + timedelta(days=lag),
            "product": "Debt collection",
            "sub_product": rnd.choice(DEBTS),
            "issue": issue,
            "sub_issue": rnd.choice(ISSUES[issue]) if issue else None,
            "company": f"Company {rnd.randrange(30)}",
            "state": state,
            "company_response": rnd.choice(RESPONSES),
            "timely": None if i % 60 == 0 else rnd.random() < 0.95,
            "submitted_via": "Web" if state == "WY" else rnd.choice(CHANNELS),
            "year_month": f"{received:%Y-%m}",
            "processing_lag_days": lag,
        })
    return docs


CUBE_RESPONSES = {"Closed with explanation": "resp_explanation",
                  "Closed with non-monetary relief": "resp_non_monetary_relief",
                  "Closed with monetary relief": "resp_monetary_relief",
                  "Untimely response": "resp_untimely", "In progress": "resp_in_progress"}


def cube_rows(docs: list[dict], window) -> list[dict]:
    """The monthly cube as processing/transform.py::monthly_cube + database/aggregates.py
    cube_documents write it (same dimensions and additive measures, in_window flag)."""
    first, last = f"{window[0]:%Y-%m}", f"{window[1]:%Y-%m}"
    cells: dict[tuple, dict] = {}
    for d in docs:
        key = (d["year_month"], d["state"], d["issue"], d["sub_product"], d["submitted_via"])
        cell = cells.setdefault(key, {
            "complaints": 0, "timely_yes": 0, "timely_known": 0, "resp_other": 0,
            "resp_none": 0, "lag_sum": 0, "lag_n": 0, **{c: 0 for c in CUBE_RESPONSES.values()}})
        cell["complaints"] += 1
        cell["timely_yes"] += d["timely"] is True
        cell["timely_known"] += d["timely"] is not None
        response = d["company_response"]
        column = "resp_none" if response is None else CUBE_RESPONSES.get(response, "resp_other")
        cell[column] += 1
        if d["processing_lag_days"] is not None:
            cell["lag_sum"] += d["processing_lag_days"]
            cell["lag_n"] += 1
    return [{"year_month": k[0], "state": k[1], "issue": k[2], "sub_product": k[3],
             "submitted_via": k[4], **v, "in_window": first <= k[0] < last}
            for k, v in cells.items()]


def build_dashboard_collections(db) -> None:
    """The agg_* collections, built with the same queries as database/aggregates.py
    (that module also needs MinIO and PySpark, which the dashboard image does not have)."""
    window = queries.analysis_window(db)
    start, end = window
    built_at = datetime.now(timezone.utc)

    def put(name, rows):
        docs = [{**r, "window_start": start, "window_end": end, "built_at": built_at} for r in rows]
        if docs:
            db[name].insert_many(docs)

    q1 = queries.top_sub_issues(db, start, end, limit=None)
    put("agg_issue", [{**r, "with_issue": q1["with_issue"], "without_issue": q1["without_issue"]}
                      for r in q1["issues"]])
    put("agg_sub_issue", [{**r, "with_sub_issue": q1["with_sub_issue"],
                           "without_sub_issue": q1["without_sub_issue"]} for r in q1["sub_issues"]])
    put("agg_sub_issue_monthly", queries.sub_issue_trend(db, start=start, end=end))
    put("agg_issue_by_sub_product", queries.issue_mix_by_sub_product(db, start, end))
    put("agg_state", queries.complaints_by_state(db, start, end))
    put("agg_state_issue_mix", queries.issue_mix_vs_national(db, start, end))
    put("agg_response", [{"scope": "national", "state": None,
                          **queries.response_categories(db, start, end)}]
        + [{"scope": "state", **r} for r in queries.responses_by_state(db, start, end)
           if r["state"] is not None])
    put("agg_timely", [{"by": by or "overall", **r} for by in (None, "state", "month")
                       for r in queries.timely_rate(db, start, end, by=by)])
    put("agg_response_by_issue", queries.response_by_issue(db, start, end))
    put("agg_monthly", queries.monthly_volume(db, start, end))
    put("agg_yearly", queries.yearly_volume(db, start, end))
    channels = queries.complaints_by_channel(db, start, end)
    put("agg_channel", [{**r, "with_channel": channels["with_channel"],
                         "without_channel": channels["without_channel"]}
                        for r in channels["channels"]])
    put("agg_channel_yearly", queries.channel_trend(db, start, end))
    put("agg_lag", [queries.processing_lag(db, start, end)])
    put("agg_lag_monthly", queries.processing_lag_trend(db, start, end))
    put("agg_overview", [queries.overview(db, start, end)])
    put("agg_cube_monthly", cube_rows(list(db["complaints"].find({}, {"_id": 0})), window))
    db["quality_reports"].insert_one({
        "_id": "20240821T020000Z-test", "run_id": "20240821T020000Z-test", "passed": True,
        "date_received_min": "2017-03-01", "date_received_max": "2024-08-20",
        "rows_product": 2410, "rows_quarantined": 10, "rows_valid": 2400,
        "duplicates_removed": 0, "rows_curated": 2400, "quarantine_share": 0.0041,
        "max_quarantine_share": 0.05, "quarantined_by_reason": {"unknown_state": 10},
        "null_rate": {"state": 0.17, "issue": 0.25}, "inputs": {"historical": "raw/x.zip"}})
    db["load_runs"].insert_one({
        "_id": "20240821T030000Z-test", "status": "success", "source": "curated",
        "started_at": datetime(2024, 8, 21, 3), "finished_at": datetime(2024, 8, 21, 3, 5),
        "rows_read": 2400, "inserted": 2400, "matched": 0, "modified": 0, "rejected": 0})
    db["raw_manifest"].insert_one({
        "_id": "raw/historical/ingest_date=2024-08-21/complaints.csv.zip",
        "object": "raw/historical/ingest_date=2024-08-21/complaints.csv.zip",
        "kind": "historical", "size_bytes": 1_000_000, "last_modified": datetime(2024, 8, 21),
        "built_at": built_at})


@pytest.fixture(scope="module")
def seeded():
    """Fill TEST_DB once for the module; drop it (and EMPTY_DB) at the end."""
    client = mongo_client.get_client()
    client.drop_database(TEST_DB)
    client.drop_database(EMPTY_DB)
    db = client[TEST_DB]
    db["complaints"].insert_many(synthetic_complaints())
    build_dashboard_collections(db)
    yield db
    client.drop_database(TEST_DB)
    client.drop_database(EMPTY_DB)
    client.close()


def _fresh_caches():
    """Streamlit caches live for the whole process: clear them so each test reads its own DB."""
    st.cache_data.clear()
    st.cache_resource.clear()


@pytest.fixture()
def with_data(seeded, monkeypatch):
    monkeypatch.setenv("MONGO_DB", TEST_DB)
    _fresh_caches()
    yield seeded
    _fresh_caches()


@pytest.fixture()
def no_data(seeded, monkeypatch):
    monkeypatch.setenv("MONGO_DB", EMPTY_DB)
    _fresh_caches()
    yield
    _fresh_caches()


@pytest.fixture()
def mongo_down(monkeypatch):
    """Nothing listens on port 1: every MongoDB call fails after the 2-3 s timeout."""
    monkeypatch.setenv("MONGO_HOST", "127.0.0.1")
    monkeypatch.setenv("MONGO_PORT", "1")
    _fresh_caches()
    yield
    _fresh_caches()


def run(page: str) -> AppTest:
    return AppTest.from_file(str(PAGES[page]), default_timeout=TIMEOUT).run()


def texts(elements) -> str:
    return " ".join(str(e.value) for e in elements)


def assert_no_exception(at: AppTest) -> None:
    assert not at.exception, [e.value for e in at.exception]


# ---------------------------------------------------------------------------
# Every page: with data, with an empty database, with MongoDB unreachable
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("page", list(PAGES))
def test_page_renders_with_data(with_data, page):
    at = run(page)
    assert_no_exception(at)
    assert not at.error, texts(at.error)
    assert len(at.metric) >= 1  # every page starts with headline tiles
    assert "Data last updated" in texts(at.caption)


@pytest.mark.parametrize("page", list(PAGES))
def test_page_with_empty_database_shows_a_message(no_data, page):
    at = run(page)
    assert_no_exception(at)
    assert not at.error, texts(at.error)
    assert "not built yet" in texts(at.info) or "No " in texts(at.info)


@pytest.mark.parametrize("page", list(PAGES))
def test_page_when_mongodb_is_down_shows_a_friendly_message(mongo_down, page):
    at = run(page)
    assert_no_exception(at)
    assert "MongoDB is not reachable" in texts(at.error)
    assert not at.metric  # nothing is shown as if it were data


# ---------------------------------------------------------------------------
# Home and Explorer details
# ---------------------------------------------------------------------------

def metric(at: AppTest, label: str) -> str:
    return next(m.value for m in at.metric if m.label == label)


def test_home_links_the_new_pages(with_data):
    at = run("home")
    assert metric(at, "Complaints in window") == f"{queries.overview(with_data)['complaints_in_window']:,}"
    markdown = " ".join(str(m.value) for m in at.markdown)
    assert "Volume, channel and processing lag" in markdown
    assert "Project scope" in markdown


def test_explorer_default_filters_reproduce_the_aggregates(with_data):
    """Default range = analysis window: same totals as agg_overview / agg_response / agg_timely."""
    at = run("explorer")
    assert_no_exception(at)
    overview = with_data["agg_overview"].find_one()
    national = with_data["agg_response"].find_one({"scope": "national"})
    timely = with_data["agg_timely"].find_one({"by": "overall"})
    assert metric(at, "Complaints") == f"{overview['complaints_in_window']:,}"
    assert metric(at, "Relief rate") == f"{national['relief_pct']:.1f}%"
    assert metric(at, "Timely response rate") == f"{timely['rate_pct']:.1f}%"
    assert "✅ matches" in texts(at.caption)


def test_explorer_empty_selection_means_all(with_data):
    at = run("explorer")
    total = metric(at, "Complaints")
    for key in ("explorer_state", "explorer_issue", "explorer_sub_product",
                "explorer_submitted_via"):
        at.multiselect(key=key).set_value([])
    at.run()
    assert_no_exception(at)
    assert metric(at, "Complaints") == total
    assert "all categories" in texts(at.caption)


def test_explorer_reversed_date_range_shows_an_error_not_a_traceback(with_data):
    at = run("explorer")
    at.selectbox(key="explorer_start").set_value("2024-06")
    at.selectbox(key="explorer_end").set_value("2018-01")
    at.run()
    assert_no_exception(at)
    assert "is after the last month" in texts(at.error)
    assert not at.metric  # no numbers for an impossible range


def test_explorer_category_with_no_rows_shows_a_message(with_data):
    """WY only ever uses the Web channel, so WY + Phone matches nothing."""
    at = run("explorer")
    at.multiselect(key="explorer_state").set_value(["WY"])
    at.multiselect(key="explorer_submitted_via").set_value(["Phone"])
    at.run()
    assert_no_exception(at)
    assert "No complaints match these filters" in texts(at.info)
    assert not at.error


def test_explorer_not_recorded_value_and_small_group(with_data):
    """Complaints without a state can be selected; a small selection hides its rates (R5)."""
    at = run("explorer")
    at.multiselect(key="explorer_state").set_value(["(not recorded)"])
    at.selectbox(key="explorer_start").set_value("2020-01")
    at.selectbox(key="explorer_end").set_value("2020-06")
    at.run()
    assert_no_exception(at)
    assert int(metric(at, "Complaints").replace(",", "")) > 0
    assert metric(at, "Relief rate") == "too few complaints"


def test_explorer_months_after_the_window_are_flagged(with_data):
    at = run("explorer")
    at.selectbox(key="explorer_end").set_value("2024-08")
    at.run()
    assert_no_exception(at)
    assert "still incomplete" in texts(at.warning)
    at.selectbox(key="explorer_start").set_value("2017-03")
    at.run()
    assert "2017-05" in texts(at.warning)


def test_explorer_reset_button_restores_the_window(with_data):
    at = run("explorer")
    default = metric(at, "Complaints")
    at.multiselect(key="explorer_state").set_value(["TX"])
    at.run()
    assert metric(at, "Complaints") != default
    at.button[0].click().run()
    assert metric(at, "Complaints") == default


# ---------------------------------------------------------------------------
# Project scope page (what the brief required, what we added): no database needed
# ---------------------------------------------------------------------------

def run_scope() -> AppTest:
    return AppTest.from_file(str(SCOPE_PAGE), default_timeout=TIMEOUT).run()


def scope_rows():
    from dashboard.brief_coverage import counts, load_coverage
    rows = load_coverage()["rows"]
    return rows, counts(rows)


def test_scope_page_shows_the_honest_list_and_the_counts():
    rows, n = scope_rows()
    at = run_scope()
    assert_no_exception(at)
    assert "403" in texts(at.warning)                       # the honest list, at the top
    assert metric(at, "Required: done") == str(n[("Required", "Done")])
    assert metric(at, "Done differently") == str(n[("Required", "Done differently")])
    assert metric(at, "Not done") == str(n[("Required", "Not done")])
    assert metric(at, "Still to write") == str(n[("Required", "Document still to write")])
    assert metric(at, "Extra work") == str(n[("Extra", "Extra")])
    assert f"{len(rows)} of {len(rows)} rows." in texts(at.caption)


def test_scope_page_works_when_mongodb_is_down(mongo_down):
    at = run_scope()
    assert_no_exception(at)
    assert not at.error, texts(at.error)
    assert len(at.metric) == 6


def test_scope_page_filters_by_group_and_status():
    rows, n = scope_rows()
    at = run_scope()
    at.multiselect(key="scope_group").set_value(["Required"])
    at.multiselect(key="scope_status").set_value(["Not done", "Document still to write"])
    at.run()
    assert_no_exception(at)
    wanted = n[("Required", "Not done")] + n[("Required", "Document still to write")]
    assert f"{wanted} of {len(rows)} rows." in texts(at.caption)
    at.multiselect(key="scope_group").set_value(["Extra"])
    at.run()
    assert "No rows match" in texts(at.info)                # Extra rows never have these statuses

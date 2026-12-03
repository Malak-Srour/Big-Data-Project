"""Reusable MongoDB queries for the analysis notebook and the dashboard.

One function per question in docs/questions.md, using the metric definitions in
docs/metrics.md. Every function reads collection `complaints` and returns plain
Python (dicts and lists of flat dicts), ready for pandas / Streamlit.

Sections:
    Shared helpers (analysis window, small-group rule, overview)
    A. Sub-issue breakdown           Q1-Q3
    B. Regional (state) variation    Q4-Q5
    C. Company response categories   Q6-Q8
    D. Common measures               volume by month / year, submission channel,
                                     processing lag (M11-M15)

Dates: `start` is inclusive, `end` is EXCLUSIVE (the first day after the window).
When they are None, the analysis window of metrics.md R2/R3 is used.
"""

from __future__ import annotations

import json
from datetime import datetime
from functools import lru_cache
from pathlib import Path

COMPLAINTS = "complaints"

# ---------------------------------------------------------------------------
# Shared helpers (common rules, docs/metrics.md section 1)
# ---------------------------------------------------------------------------

WINDOW_START = datetime(2017, 5, 1)  # R2: first full month of the revised categories
MIN_GROUP_SIZE = 100  # R5: shares are only shown for groups with >= 100 complaints
LIMITATIONS_NOTE = (  # R6: shown under every chart and report section
    "Published complaints only; counts do not measure company quality, "
    "market share or the true prevalence of problems."
)
POPULATION_FILE = Path(__file__).resolve().parent / "reference" / "state_population.json"


def _month_start(year: int, month: int) -> datetime:
    """First day of a month; month may be <= 0 (it rolls back into earlier years)."""
    year, month = year + (month - 1) // 12, (month - 1) % 12 + 1
    return datetime(year, month, 1)


def analysis_window(db) -> tuple[datetime, datetime]:
    """R2/R3: (start, end_exclusive) of the analysis window.

    The window ends on the last day of month M-2, where M is the month of the newest
    `date_received` in the data, so end_exclusive = first day of month M-1.
    Example: newest complaint on 20 Nov 2026 -> window 2017-05-01 .. 2026-09-30.
    """
    newest = db[COMPLAINTS].find_one(
        {"date_received": {"$ne": None}}, {"date_received": 1}, sort=[("date_received", -1)]
    )
    if newest is None:
        raise ValueError("collection 'complaints' is empty: load the data first")
    latest = newest["date_received"]
    return WINDOW_START, _month_start(latest.year, latest.month - 1)


def _window_match(db, start, end) -> dict:
    """$match stage for the window; missing bounds come from analysis_window()."""
    if start is None or end is None:
        default_start, default_end = analysis_window(db)
        start, end = start or default_start, end or default_end
    return {"$match": {"date_received": {"$gte": start, "$lt": end}}}


@lru_cache(maxsize=1)
def state_population() -> dict[str, int]:
    """Census 2020 resident population, 50 states + DC (metrics.md M6)."""
    return json.loads(POPULATION_FILE.read_text(encoding="utf-8"))["population"]


def overview(db, start=None, end=None) -> dict:
    """Headline numbers for the dashboard home page (one flat dict).

        {"window_start", "window_end", "complaints_in_window", "complaints_total",
         "oldest_date_received", "newest_date_received",
         "states", "issues", "companies"}   <- distinct non-null values in the window
    """
    match = _window_match(db, start, end)
    window = match["$match"]["date_received"]
    complaints = db[COMPLAINTS]
    # Oldest / newest use the date_received index, so they are instant.
    has_date = {"date_received": {"$ne": None}}
    oldest = complaints.find_one(has_date, {"date_received": 1}, sort=[("date_received", 1)])
    newest = complaints.find_one(has_date, {"date_received": 1}, sort=[("date_received", -1)])
    # One pass over the window: the count and the set of distinct values per field.
    pipeline = [match, {"$group": {
        "_id": None,
        "complaints": {"$sum": 1},
        "states": {"$addToSet": "$state"},
        "issues": {"$addToSet": "$issue"},
        "companies": {"$addToSet": "$company"},
    }}]
    stats = next(complaints.aggregate(pipeline, allowDiskUse=True), {})

    def distinct(field):  # $addToSet also keeps null, which is not a value: drop it
        return len([v for v in stats.get(field, []) if v is not None])

    return {
        "window_start": window["$gte"],
        "window_end": window["$lt"],
        "complaints_in_window": stats.get("complaints", 0),
        "complaints_total": complaints.estimated_document_count(),
        "oldest_date_received": oldest["date_received"] if oldest else None,
        "newest_date_received": newest["date_received"] if newest else None,
        "states": distinct("states"),
        "issues": distinct("issues"),
        "companies": distinct("companies"),
    }


# ---------------------------------------------------------------------------
# A. Sub-issue breakdown (Q1-Q3)
# ---------------------------------------------------------------------------

TOP_TREND_SUB_ISSUES = 5  # M3: the trend shows the top 5 sub-issues by M2
DATE_FORMATS = {"month": "%Y-%m", "year": "%Y"}  # sub_issue_trend(freq=...)


def top_sub_issues(db, start=None, end=None, limit: int | None = 10) -> dict:
    """Q1 - issue shares (M1) and sub-issue shares (M2).

    One aggregation counts complaints per (issue, sub_issue) pair; the totals are
    added up in Python. Returns:
        {"complaints":        all complaints in the window,
         "with_issue":        denominator of M1 (issue not null),
         "without_issue":     reported separately (R4),
         "with_sub_issue":    denominator of M2 (sub_issue not null),
         "without_sub_issue": "n complaints without a sub-issue" (R4),
         "issues":     [{"issue", "count", "share_pct", "with_sub_issue", "without_sub_issue"}],
         "sub_issues": [{"issue", "sub_issue", "count", "share_pct", "share_within_issue_pct"}]}
    A sub-issue row is an (issue, sub_issue) pair, because a few sub-issue names are
    used under two issues (e.g. "Frequent or repeated messages"). Both lists are
    sorted largest first; `limit` cuts the sub-issue list (None = all).
    """
    pipeline = [
        _window_match(db, start, end),
        {"$group": {"_id": {"issue": "$issue", "sub_issue": "$sub_issue"}, "count": {"$sum": 1}}},
    ]
    # A field missing from the documents is left out of _id, hence .get().
    pairs = [(d["_id"].get("issue"), d["_id"].get("sub_issue"), d["count"])
             for d in db[COMPLAINTS].aggregate(pipeline)]

    # Per issue: all its complaints, and how many of them have a sub-issue.
    issue_total: dict[str, int] = {}
    issue_with_sub: dict[str, int] = {}
    for issue, sub_issue, n in pairs:
        if issue is None:
            continue
        issue_total[issue] = issue_total.get(issue, 0) + n
        if sub_issue is not None:
            issue_with_sub[issue] = issue_with_sub.get(issue, 0) + n

    complaints = sum(n for _, _, n in pairs)
    with_issue = sum(issue_total.values())
    with_sub_issue = sum(n for _, sub_issue, n in pairs if sub_issue is not None)

    issues = [{
        "issue": issue,
        "count": n,
        "share_pct": _pct(n, with_issue),
        "with_sub_issue": issue_with_sub.get(issue, 0),
        "without_sub_issue": n - issue_with_sub.get(issue, 0),
    } for issue, n in sorted(issue_total.items(), key=lambda kv: -kv[1])]

    sub_issues = [{
        "issue": issue,
        "sub_issue": sub_issue,
        "count": n,
        "share_pct": _pct(n, with_sub_issue),
        # Denominator: complaints with this issue and a non-null sub-issue (M2).
        "share_within_issue_pct": _pct(n, issue_with_sub.get(issue, 0)),
    } for issue, sub_issue, n in sorted(pairs, key=lambda p: -p[2]) if sub_issue is not None]

    return {
        "complaints": complaints,
        "with_issue": with_issue,
        "without_issue": complaints - with_issue,
        "with_sub_issue": with_sub_issue,
        "without_sub_issue": complaints - with_sub_issue,
        "issues": issues,
        "sub_issues": sub_issues[:limit] if limit else sub_issues,
    }


def top_sub_issue_names(db, start=None, end=None, n: int = TOP_TREND_SUB_ISSUES) -> list[str]:
    """Names of the n sub-issues with the highest M2 share in the window (for M3).

    Counted by name: a name used under two issues adds up both parts.
    """
    pipeline = [
        _window_match(db, start, end),
        {"$match": {"sub_issue": {"$ne": None}}},
        {"$group": {"_id": "$sub_issue", "count": {"$sum": 1}}},
        {"$sort": {"count": -1, "_id": 1}},
        {"$limit": n},
    ]
    return [d["_id"] for d in db[COMPLAINTS].aggregate(pipeline)]


def sub_issue_trend(db, sub_issues: list[str] | None = None, freq: str = "month",
                    start=None, end=None) -> list[dict]:
    """Q2 - monthly count of the top sub-issues (M3) and their share of the month.

    `sub_issues` = list of sub-issue names; None = the top 5 by M2 over the window.
    One row per period and sub-issue (count 0 when a sub-issue has no complaints in
    that period, so chart lines have no gaps), sorted by period:
        {"period", "sub_issue", "count", "period_total", "share_pct"}
    `period` is "YYYY-MM" (freq="month") or "YYYY" (freq="year").
    `period_total` = ALL complaints received in that period (any sub-issue or none),
    so share_pct shows mix changes that overall growth would hide.
    """
    if freq not in DATE_FORMATS:
        raise ValueError(f"freq must be one of {list(DATE_FORMATS)}")
    if sub_issues is None:
        sub_issues = top_sub_issue_names(db, start, end)
    period = {"$dateToString": {"format": DATE_FORMATS[freq], "date": "$date_received"}}
    # Sub-issues we do not follow are grouped under None: they only count in the total.
    followed = {"$cond": [{"$in": ["$sub_issue", sub_issues]}, "$sub_issue", None]}
    pipeline = [
        _window_match(db, start, end),
        {"$group": {"_id": {"period": period, "sub_issue": followed}, "count": {"$sum": 1}}},
    ]
    totals: dict[str, int] = {}
    counts: dict[tuple[str, str], int] = {}
    for doc in db[COMPLAINTS].aggregate(pipeline):
        key = doc["_id"]
        totals[key["period"]] = totals.get(key["period"], 0) + doc["count"]
        if key.get("sub_issue") is not None:
            counts[(key["period"], key["sub_issue"])] = doc["count"]

    rows = []
    for p in sorted(totals):
        for name in sub_issues:
            n = counts.get((p, name), 0)
            rows.append({"period": p, "sub_issue": name, "count": n,
                         "period_total": totals[p], "share_pct": _pct(n, totals[p])})
    return rows


def issue_mix_by_sub_product(db, start=None, end=None) -> list[dict]:
    """Q3 - issue share by type of debt (M4), R5 applied per sub-product.

    Denominator = complaints with that sub_product (and an issue, R4). "I do not know"
    and "Other debt" stay their own sub-products. Complaints without a sub-product
    are left out. Sub-products with fewer than MIN_GROUP_SIZE complaints get
    share_pct = None and too_few = True. Sorted by sub-product size, then by count:
        {"sub_product", "issue", "sub_product_complaints", "count", "share_pct", "too_few"}
    """
    pipeline = [
        _window_match(db, start, end),
        {"$match": {"sub_product": {"$ne": None}, "issue": {"$ne": None}}},
        {"$group": {"_id": {"sub_product": "$sub_product", "issue": "$issue"},
                    "count": {"$sum": 1}}},
    ]
    counts = [(d["_id"]["sub_product"], d["_id"]["issue"], d["count"])
              for d in db[COMPLAINTS].aggregate(pipeline)]

    per_product: dict[str, int] = {}
    for product, _, n in counts:
        per_product[product] = per_product.get(product, 0) + n

    rows = []
    for product, issue, n in counts:
        too_few = per_product[product] < MIN_GROUP_SIZE
        rows.append({
            "sub_product": product,
            "issue": issue,
            "sub_product_complaints": per_product[product],
            "count": n,
            "share_pct": None if too_few else _pct(n, per_product[product]),
            "too_few": too_few,
        })
    return sorted(rows, key=lambda r: (-r["sub_product_complaints"], r["sub_product"], -r["count"]))


# ---------------------------------------------------------------------------
# B. Regional (state) variation (Q4-Q5)
# ---------------------------------------------------------------------------

def complaints_by_state(db, start=None, end=None) -> list[dict]:
    """Q4 - complaints per state (M5) and per 100,000 residents (M6).

    One row per state code found in the data, largest count first:
        {"state", "complaints", "population", "per_100k"}
    `population` / `per_100k` are None for territories, military codes and the
    row with state = None (complaints without a state), which M5 reports separately.
    """
    pipeline = [
        _window_match(db, start, end),
        {"$group": {"_id": "$state", "complaints": {"$sum": 1}}},
        {"$sort": {"complaints": -1}},
    ]
    population = state_population()
    rows = []
    for doc in db[COMPLAINTS].aggregate(pipeline):
        pop = population.get(doc["_id"])
        rows.append({
            "state": doc["_id"],
            "complaints": doc["complaints"],
            "population": pop,
            "per_100k": round(doc["complaints"] / pop * 100_000, 2) if pop else None,
        })
    return rows


def issue_mix_vs_national(db, start=None, end=None, top_n: int | None = None) -> list[dict]:
    """Q5 - how each state's issue mix differs from the national mix (M7).

    For every state and issue: the issue's share in the state, its national share,
    and the difference in percentage points (state - national). Complaints without
    a state or an issue are left out of the shares (R4). States with fewer than
    MIN_GROUP_SIZE complaints get shares = None and too_few = True (R5).

    Rows are sorted by state, then by the absolute difference (largest first);
    `top_n` keeps only the N most different issues per state.
        {"state", "issue", "state_complaints", "count", "state_share_pct",
         "national_share_pct", "diff_pp", "too_few"}
    """
    pipeline = [
        _window_match(db, start, end),
        {"$match": {"state": {"$ne": None}, "issue": {"$ne": None}}},
        {"$group": {"_id": {"state": "$state", "issue": "$issue"}, "count": {"$sum": 1}}},
    ]
    counts = [(d["_id"]["state"], d["_id"]["issue"], d["count"])
              for d in db[COMPLAINTS].aggregate(pipeline)]

    national: dict[str, int] = {}
    per_state: dict[str, int] = {}
    for state, issue, n in counts:
        national[issue] = national.get(issue, 0) + n
        per_state[state] = per_state.get(state, 0) + n
    national_total = sum(national.values())

    by_state: dict[str, list[dict]] = {}
    for state, issue, n in counts:
        too_few = per_state[state] < MIN_GROUP_SIZE
        national_pct = 100 * national[issue] / national_total
        state_pct = None if too_few else 100 * n / per_state[state]
        by_state.setdefault(state, []).append({
            "state": state,
            "issue": issue,
            "state_complaints": per_state[state],
            "count": n,
            "state_share_pct": None if too_few else round(state_pct, 2),
            "national_share_pct": round(national_pct, 2),
            "diff_pp": None if too_few else round(state_pct - national_pct, 2),
            "too_few": too_few,
        })

    rows = []
    for state in sorted(by_state):
        group = sorted(by_state[state], key=lambda r: -abs(r["diff_pp"] or 0))
        rows.extend(group[:top_n] if top_n else group)
    return rows


# ---------------------------------------------------------------------------
# C. Company response categories (Q6-Q8)
# ---------------------------------------------------------------------------

IN_PROGRESS = "In progress"
MONETARY = "Closed with monetary relief"
NON_MONETARY = "Closed with non-monetary relief"


def _response_counts(db, start, end, field: str | None = None, extra: dict | None = None) -> dict:
    """{group value: {company_response: count}}; one group (key None) when field is None."""
    pipeline = [_window_match(db, start, end)]
    if extra:
        pipeline.append({"$match": extra})
    pipeline.append({"$group": {
        "_id": {"group": f"${field}" if field else None, "response": "$company_response"},
        "count": {"$sum": 1},
    }})
    groups: dict = {}
    for doc in db[COMPLAINTS].aggregate(pipeline):
        # A field missing from the documents is left out of _id, hence .get().
        key = doc["_id"]
        groups.setdefault(key.get("group"), {})[key.get("response")] = doc["count"]
    return groups


def _pct(part: int, whole: int) -> float | None:
    return round(100 * part / whole, 2) if whole else None


def summarize_responses(counts: dict, min_group: int = 0) -> dict:
    """M8 + M9 from {company_response: count}.

    Denominator = final responses (not null and not "In progress"). "In progress"
    and missing responses are counted separately and never enter the shares.
    When there are fewer than `min_group` final responses (R5), the shares are None.
    """
    in_progress = counts.get(IN_PROGRESS, 0)
    no_response = counts.get(None, 0)
    final = {r: n for r, n in counts.items() if r not in (None, IN_PROGRESS)}
    total = sum(final.values())
    too_few = total < min_group
    monetary, non_monetary = final.get(MONETARY, 0), final.get(NON_MONETARY, 0)

    def share(n):
        return None if too_few else _pct(n, total)

    return {
        "final_responses": total,
        "in_progress": in_progress,
        "in_progress_pct": _pct(in_progress, total + in_progress),
        "no_response": no_response,
        "shares_pct": {r: share(n) for r, n in sorted(final.items(), key=lambda kv: -kv[1])},
        "relief_pct": share(monetary + non_monetary),
        "monetary_relief_pct": share(monetary),
        "non_monetary_relief_pct": share(non_monetary),
        "too_few": too_few,
    }


def response_categories(db, start=None, end=None, state: str | None = None) -> dict:
    """Q6 - how complaints are closed: category shares (M8) and relief rate (M9).

    Nationally, or for one `state`. Returns one summary dict (see summarize_responses).
    """
    extra = {"state": state} if state else None
    counts = _response_counts(db, start, end, extra=extra).get(None, {})
    return summarize_responses(counts, min_group=MIN_GROUP_SIZE if state else 0)


def responses_by_state(db, start=None, end=None) -> list[dict]:
    """Q6 per state (dashboard state filter): one summary row per state, R5 applied."""
    groups = _response_counts(db, start, end, field="state")
    return [{"state": s, **summarize_responses(c, MIN_GROUP_SIZE)}
            for s, c in sorted(groups.items(), key=lambda kv: (kv[0] is None, kv[0] or ""))]


def timely_rate(db, start=None, end=None, by: str | None = None) -> list[dict]:
    """Q7 - timely response rate (M10), overall (`by=None`), by "state" or by "month".

    Denominator = complaints with `timely` not null. Rows:
        {"group", "timely", "with_value", "rate_pct", "too_few"}
    `group` is None (overall), the state code, or "YYYY-MM". R5 applies to states.
    """
    keys = {None: None, "state": "$state",
            "month": {"$dateToString": {"format": "%Y-%m", "date": "$date_received"}}}
    if by not in keys:
        raise ValueError(f"by must be one of {list(keys)}")
    pipeline = [
        _window_match(db, start, end),
        {"$match": {"timely": {"$ne": None}}},
        {"$group": {"_id": keys[by], "with_value": {"$sum": 1},
                    "timely": {"$sum": {"$cond": ["$timely", 1, 0]}}}},
        {"$sort": {"_id": 1}},
    ]
    rows = []
    for doc in db[COMPLAINTS].aggregate(pipeline):
        too_few = by == "state" and doc["with_value"] < MIN_GROUP_SIZE
        rows.append({
            "group": doc["_id"],
            "timely": doc["timely"],
            "with_value": doc["with_value"],
            "rate_pct": None if too_few else _pct(doc["timely"], doc["with_value"]),
            "too_few": too_few,
        })
    return rows


def response_by_issue(db, start=None, end=None) -> list[dict]:
    """Q8 - response categories and relief rate per issue (M8, M9), R5 applied.

    One summary row per issue, highest relief rate first (too-few issues last).
    Complaints without an issue are left out (R4).
    """
    groups = _response_counts(db, start, end, field="issue")
    rows = [{"issue": i, **summarize_responses(c, MIN_GROUP_SIZE)}
            for i, c in groups.items() if i is not None]
    return sorted(rows, key=lambda r: (r["relief_pct"] is None, -(r["relief_pct"] or 0)))


# ---------------------------------------------------------------------------
# D. Common measures: volume, submission channel, processing lag (M11-M15)
# ---------------------------------------------------------------------------
# These work on every document, also on complaints loaded before the derived
# fields year_month / processing_lag_days existed: the month comes from
# date_received and a missing lag is computed from the two dates.

MONTH = {"$dateToString": {"format": "%Y-%m", "date": "$date_received"}}
YEAR = {"$year": "$date_received"}
# M14: days from receipt to sending to the company (CFPB routing lag, NOT the time
# the company took to resolve the complaint). Null when the sent date is missing.
LAG_DAYS = {"$ifNull": ["$processing_lag_days", {"$dateDiff": {
    "startDate": "$date_received", "endDate": "$date_sent_to_company", "unit": "day"}}]}


def _window_bounds(db, start, end) -> tuple[datetime, datetime]:
    """(start, end_exclusive) actually used: the given bounds, else the analysis window."""
    window = _window_match(db, start, end)["$match"]["date_received"]
    return window["$gte"], window["$lt"]


def _months(start: datetime, end: datetime) -> list[str]:
    """Every "YYYY-MM" that has at least one day in [start, end)."""
    months, current = [], _month_start(start.year, start.month)
    while current < end:
        months.append(f"{current:%Y-%m}")
        current = _month_start(current.year, current.month + 1)
    return months


def _year_coverage(start: datetime, end: datetime) -> dict[int, tuple[int, bool]]:
    """year -> (number of its months in [start, end), True if the whole year is inside)."""
    first_full = start if start == _month_start(start.year, start.month) else \
        _month_start(start.year, start.month + 1)
    coverage: dict[int, tuple[int, bool]] = {}
    for month in _months(start, end):
        year = int(month[:4])
        complete = first_full <= datetime(year, 1, 1) and datetime(year + 1, 1, 1) <= end
        coverage[year] = (coverage.get(year, (0, complete))[0] + 1, complete)
    return coverage


def _change(current: int, previous: int | None) -> tuple[int | None, float | None]:
    """(difference, % change) against a previous period; None when there is none."""
    if previous is None:
        return None, None
    return current - previous, _pct(current - previous, previous)


def monthly_volume(db, start=None, end=None) -> list[dict]:
    """M11 - complaints per month, month-on-month and year-on-year change.

    One row per calendar month of the window, oldest first (0 for a month without
    complaints, so the series has no gaps):
        {"month": "YYYY-MM", "complaints",
         "prev_month", "mom_change", "mom_change_pct",    # previous month
         "prev_year", "yoy_change", "yoy_change_pct"}     # same month one year earlier
    A change is None when the period it compares with is outside the window
    (e.g. the first month, or the first 12 months for year-on-year). The newest
    months are left out by R3 because they are still incomplete.
    """
    start, end = _window_bounds(db, start, end)
    pipeline = [{"$match": {"date_received": {"$gte": start, "$lt": end}}},
                {"$group": {"_id": MONTH, "complaints": {"$sum": 1}}}]
    counts = {d["_id"]: d["complaints"] for d in db[COMPLAINTS].aggregate(pipeline)}
    months = _months(start, end)
    in_window = set(months)
    rows = []
    for month in months:
        year, mon = int(month[:4]), int(month[5:])
        n = counts.get(month, 0)
        prev_m = f"{_month_start(year, mon - 1):%Y-%m}"
        prev_y = f"{year - 1}-{mon:02d}"
        prev_month = counts.get(prev_m, 0) if prev_m in in_window else None
        prev_year = counts.get(prev_y, 0) if prev_y in in_window else None
        mom, mom_pct = _change(n, prev_month)
        yoy, yoy_pct = _change(n, prev_year)
        rows.append({"month": month, "complaints": n,
                     "prev_month": prev_month, "mom_change": mom, "mom_change_pct": mom_pct,
                     "prev_year": prev_year, "yoy_change": yoy, "yoy_change_pct": yoy_pct})
    return rows


def yearly_volume(db, start=None, end=None) -> list[dict]:
    """M12 - complaints per calendar year of the window, with year-on-year change.

    Rows, oldest first:
        {"year", "complaints", "months_in_window", "complete_year",
         "monthly_average", "prev_year", "yoy_change", "yoy_change_pct"}
    `complete_year` is False when the window covers only part of the year (e.g.
    2017 starts in May, the last year stops at month M-2): compare such a year by
    its `monthly_average`, not by its total. The year-on-year change is only given
    when both years are complete.
    """
    start, end = _window_bounds(db, start, end)
    pipeline = [{"$match": {"date_received": {"$gte": start, "$lt": end}}},
                {"$group": {"_id": YEAR, "complaints": {"$sum": 1}}}]
    counts = {d["_id"]: d["complaints"] for d in db[COMPLAINTS].aggregate(pipeline)}
    rows = []
    for year, (n_months, complete) in sorted(_year_coverage(start, end).items()):
        n = counts.get(year, 0)
        prev = rows[-1] if rows and rows[-1]["year"] == year - 1 else None
        both_complete = complete and prev is not None and prev["complete_year"]
        change, change_pct = _change(n, prev["complaints"] if both_complete else None)
        rows.append({"year": year, "complaints": n, "months_in_window": n_months,
                     "complete_year": complete, "monthly_average": round(n / n_months, 1),
                     "prev_year": prev["complaints"] if both_complete else None,
                     "yoy_change": change, "yoy_change_pct": change_pct})
    return rows


def complaints_by_channel(db, start=None, end=None) -> dict:
    """M13 - complaints by submission channel (`submitted_via`) and their share.

    Denominator = complaints with a channel; complaints without one are reported
    apart (R4). Returns:
        {"complaints", "with_channel", "without_channel",
         "channels": [{"submitted_via", "count", "share_pct"}]}   largest first
    The channel says how the complaint reached the CFPB, not what consumers prefer.
    """
    pipeline = [_window_match(db, start, end),
                {"$group": {"_id": "$submitted_via", "count": {"$sum": 1}}}]
    counts = {d.get("_id"): d["count"] for d in db[COMPLAINTS].aggregate(pipeline)}
    without = counts.pop(None, 0)
    with_channel = sum(counts.values())
    channels = [{"submitted_via": c, "count": n, "share_pct": _pct(n, with_channel)}
                for c, n in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))]
    return {"complaints": with_channel + without, "with_channel": with_channel,
            "without_channel": without, "channels": channels}


def channel_trend(db, start=None, end=None) -> list[dict]:
    """M13 by year - share of each submission channel per calendar year.

    One row per year and channel (count 0 when a channel has no complaints that
    year), sorted by year, then channel:
        {"year", "submitted_via", "count", "year_with_channel", "year_without_channel",
         "share_pct", "complete_year", "too_few"}
    Denominator = that year's complaints with a channel (R4). Years with fewer
    than MIN_GROUP_SIZE such complaints get share_pct None and too_few True (R5).
    `complete_year` as in yearly_volume (shares stay comparable for partial years).
    """
    start, end = _window_bounds(db, start, end)
    pipeline = [{"$match": {"date_received": {"$gte": start, "$lt": end}}},
                {"$group": {"_id": {"year": YEAR, "channel": "$submitted_via"}, "count": {"$sum": 1}}}]
    counts: dict[tuple[int, str | None], int] = {}
    for d in db[COMPLAINTS].aggregate(pipeline):
        # A missing field is left out of _id and an explicit null is kept: two groups
        # for MongoDB, one "no channel" for us, hence the sum.
        key = (d["_id"]["year"], d["_id"].get("channel"))
        counts[key] = counts.get(key, 0) + d["count"]
    complete = {year: full for year, (_, full) in _year_coverage(start, end).items()}
    channels = sorted({c for _, c in counts if c is not None})
    rows = []
    for year in sorted({y for y, _ in counts}):
        with_channel = sum(n for (y, c), n in counts.items() if y == year and c is not None)
        too_few = with_channel < MIN_GROUP_SIZE
        for channel in channels:
            n = counts.get((year, channel), 0)
            rows.append({"year": year, "submitted_via": channel, "count": n,
                         "year_with_channel": with_channel,
                         "year_without_channel": counts.get((year, None), 0),
                         "share_pct": None if too_few else _pct(n, with_channel),
                         "complete_year": complete.get(year, False), "too_few": too_few})
    return rows


def _lag_stats_stage(group_id) -> dict:
    """$group stage with the M14/M15 statistics of LAG_DAYS (input: a {"lag": ...} projection)."""
    def within(days):
        return {"$sum": {"$cond": [{"$and": [{"$ne": ["$lag", None]}, {"$lte": ["$lag", days]}]}, 1, 0]}}
    return {"$group": {
        "_id": group_id,
        "complaints": {"$sum": 1},
        "with_lag": {"$sum": {"$cond": [{"$ne": ["$lag", None]}, 1, 0]}},
        "mean": {"$avg": "$lag"},                       # nulls are ignored
        # MongoDB 7.0+: approximate percentiles (t-digest), nulls ignored; one pass.
        "pct": {"$percentile": {"input": "$lag", "p": [0.5, 0.9], "method": "approximate"}},
        "max": {"$max": "$lag"},
        "same_day": within(0),
        "within_1": within(1),
        "within_7": within(7),
        "negative": {"$sum": {"$cond": [{"$and": [{"$ne": ["$lag", None]}, {"$lt": ["$lag", 0]}]}, 1, 0]}},
    }}


def _lag_row(doc: dict, min_group: int = 0) -> dict:
    """Flat M14/M15 row from one _lag_stats_stage result. Shares: denominator = with_lag."""
    with_lag = doc["with_lag"]
    too_few = with_lag < min_group or with_lag == 0
    pct = doc.get("pct") or [None, None]

    def share(n):
        return None if too_few else _pct(n, with_lag)

    return {
        "complaints": doc["complaints"],
        "with_lag": with_lag,
        "without_sent_date": doc["complaints"] - with_lag,     # reported apart (R4)
        "mean_days": None if too_few else round(doc["mean"], 2),
        "median_days": None if too_few else pct[0],
        "p90_days": None if too_few else pct[1],
        "max_days": doc.get("max"),
        "same_day_pct": share(doc["same_day"]),
        "within_1_day_pct": share(doc["within_1"]),
        "within_7_days_pct": share(doc["within_7"]),
        "negative": doc["negative"],                           # 0 expected (quarantine rule)
        "too_few": too_few,
    }


def processing_lag(db, start=None, end=None) -> dict:
    """M14/M15 - processing lag in days (receipt by the CFPB -> sent to the company).

    This is the CFPB ROUTING lag, NOT the time the company took to resolve the
    complaint. Complaints without a sent date are counted apart (R4) and left out
    of every statistic. Median and p90 are approximate (MongoDB $percentile, t-digest).
        {"complaints", "with_lag", "without_sent_date", "mean_days", "median_days",
         "p90_days", "max_days", "same_day_pct", "within_1_day_pct",
         "within_7_days_pct", "negative", "too_few"}
    """
    pipeline = [_window_match(db, start, end), {"$project": {"lag": LAG_DAYS}}, _lag_stats_stage(None)]
    doc = next(db[COMPLAINTS].aggregate(pipeline, allowDiskUse=True), None)
    if doc is None:
        doc = {"complaints": 0, "with_lag": 0, "same_day": 0, "within_1": 0, "within_7": 0, "negative": 0}
    return _lag_row(doc)


def processing_lag_trend(db, start=None, end=None) -> list[dict]:
    """M15 - processing lag per month of date_received, oldest first.

    One processing_lag row per month, plus "month": "YYYY-MM". Months with fewer
    than MIN_GROUP_SIZE complaints with a sent date get None statistics and
    too_few True (R5).
    """
    pipeline = [_window_match(db, start, end),
                {"$project": {"lag": LAG_DAYS, "month": MONTH}},
                _lag_stats_stage("$month"),
                {"$sort": {"_id": 1}}]
    return [{"month": d["_id"], **_lag_row(d, MIN_GROUP_SIZE)}
            for d in db[COMPLAINTS].aggregate(pipeline, allowDiskUse=True)]

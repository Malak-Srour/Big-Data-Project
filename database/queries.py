"""Reusable MongoDB queries for the analysis notebook and the dashboard.

One function per question in docs/questions.md, using the metric definitions in
docs/metrics.md. Every function reads collection `complaints` and returns plain
Python (dicts and lists of flat dicts), ready for pandas / Streamlit.

Sections:
    Shared helpers (analysis window, small-group rule, overview)
    A. Sub-issue breakdown           Q1-Q3
    B. Regional (state) variation    Q4-Q5
    C. Company response categories   Q6-Q8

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

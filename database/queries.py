"""Reusable MongoDB queries for the analysis notebook and the dashboard.

One function per question in docs/questions.md, using the metric definitions in
docs/metrics.md. Every function reads collection `complaints` and returns plain
Python (lists of dicts), ready for pandas / Streamlit.

Ownership (split agreed on 2026-11-28, each section is owned end to end):
    Shared helpers (analysis window, small-group rule)   Malak + Zahraa
    A. Sub-issue breakdown       Q1-Q3                   Zahraa
    B. Regional (state) variation Q4-Q5                  Malak
    C. Company response categories Q6-Q8                 Malak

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


# ---------------------------------------------------------------------------
# A. Sub-issue breakdown (Q1-Q3) - owner: Zahraa
# ---------------------------------------------------------------------------

def top_sub_issues(db, start=None, end=None, limit: int = 10):
    """TODO (Zahraa): Q1 - issue and sub-issue shares (M1, M2)."""
    raise NotImplementedError


def sub_issue_trend(db, sub_issues: list[str], freq: str = "month"):
    """TODO (Zahraa): Q2 - monthly counts of the top sub-issues (M3)."""
    raise NotImplementedError


def issue_mix_by_sub_product(db, start=None, end=None):
    """TODO (Zahraa): Q3 - issue share by type of debt (M4)."""
    raise NotImplementedError


# ---------------------------------------------------------------------------
# B. Regional (state) variation (Q4-Q5) - owner: Malak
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
# C. Company response categories (Q6-Q8) - owner: Malak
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

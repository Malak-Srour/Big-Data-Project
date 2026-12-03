"""Filter and measure logic of the Explorer page (pure pandas, no Streamlit).

The Explorer reads `agg_cube_monthly`: Spark's monthly cube, one row per
(year_month, state, issue, sub_product, submitted_via) with additive measures
(complaints, timely_yes, timely_known, one count per response category, lag_sum,
lag_n). Because every measure is a count or a sum, any filter can add the rows up
again (docs/metrics.md, dependency 5). This module does that, so it can be tested
without a browser (tests/test_dashboard_logic.py).

    month_options / default_range / filter_options   what the filter widgets offer
    validate_range                                   reversed or unknown months -> message
    apply_filters                                    cube -> rows of the selection
    kpis                                             headline numbers of the selection
    by_month, composition, by_state, responses       data behind the charts

Rules (docs/metrics.md): null dimension values are a group of their own and are
reported apart from the shares (R4); a share or rate is only given when its
denominator has at least MIN_GROUP_SIZE complaints (R5). Every function accepts an
empty frame and never divides by zero.
"""

from __future__ import annotations

from dataclasses import dataclass, field

import pandas as pd

from database.queries import MIN_GROUP_SIZE, WINDOW_START

# Filterable dimensions of the cube -> label shown in the dashboard.
DIMENSIONS = {
    "state": "State",
    "issue": "Issue",
    "sub_product": "Type of debt",
    "submitted_via": "Submission channel",
}
# Offered in a filter when some rows have no value; matches the null group (R4).
NOT_RECORDED = "(not recorded)"

# Response category columns of the cube (processing/transform.py CUBE_RESPONSE_COLUMNS),
# in a fixed display order. "In progress" and "no response" are not final responses.
FINAL_RESPONSES = {
    "resp_explanation": "Closed with explanation",
    "resp_non_monetary_relief": "Closed with non-monetary relief",
    "resp_monetary_relief": "Closed with monetary relief",
    "resp_untimely": "Untimely response",
    "resp_other": "Other (older categories, e.g. 'Closed')",
}
IN_PROGRESS = "resp_in_progress"
NO_RESPONSE = "resp_none"
RELIEF = ("resp_monetary_relief", "resp_non_monetary_relief")

MEASURES = ["complaints", "timely_yes", "timely_known", *FINAL_RESPONSES, IN_PROGRESS,
            NO_RESPONSE, "lag_sum", "lag_n"]
FIRST_NEW_FORMAT_MONTH = f"{WINDOW_START:%Y-%m}"  # 2017-05: revised CFPB categories (R2)


def _pct(part, whole) -> float | None:
    """Share in % rounded to 2 decimals (as database.queries._pct); None when whole is 0."""
    return round(100 * float(part) / float(whole), 2) if whole else None


def _ratio(total, count, digits: int = 2) -> float | None:
    return round(float(total) / float(count), digits) if count else None


def prepare(cube: pd.DataFrame) -> pd.DataFrame:
    """Cube documents as read from MongoDB -> a frame ready for filtering.

    Missing measure columns become 0 (e.g. a category no row has), measures are
    integers, missing dimension columns are added as null, and the dimensions
    become categoricals (fast filtering on ~200,000 rows).
    """
    frame = cube.copy()
    for column in ["year_month", *DIMENSIONS]:
        if column not in frame:
            frame[column] = None
    for column in MEASURES:
        frame[column] = (pd.to_numeric(frame[column], errors="coerce").fillna(0).astype("int64")
                         if column in frame else 0)
    if "in_window" not in frame:
        frame["in_window"] = False
    frame["in_window"] = frame["in_window"].fillna(False).astype(bool)
    for column in ["year_month", *DIMENSIONS]:
        frame[column] = frame[column].astype("category")
    keep = ["year_month", *DIMENSIONS, *MEASURES, "in_window"]
    return frame[keep]


# ---------------------------------------------------------------------------
# What the filters offer
# ---------------------------------------------------------------------------

def month_options(cube: pd.DataFrame) -> list[str]:
    """Every "YYYY-MM" of the cube, oldest first (months without a value are ignored)."""
    if cube.empty or "year_month" not in cube:
        return []
    return sorted({str(m) for m in cube["year_month"].dropna().unique()})


def default_range(cube: pd.DataFrame) -> tuple[str, str] | None:
    """First and last month of the analysis window (rows with in_window), else all months."""
    if cube.empty:
        return None
    inside = cube[cube["in_window"]] if "in_window" in cube else cube.iloc[0:0]
    months = month_options(inside) or month_options(cube)
    return (months[0], months[-1]) if months else None


def filter_options(cube: pd.DataFrame, dimension: str) -> list[str]:
    """Values of one dimension, most complaints first; NOT_RECORDED last if some rows have none."""
    if cube.empty or dimension not in cube:
        return []
    sizes = cube.groupby(dimension, dropna=True, observed=True)["complaints"].sum().sort_values(
        ascending=False, kind="stable")
    options = [str(v) for v in sizes.index]
    if cube[dimension].isna().any():
        options.append(NOT_RECORDED)
    return options


# ---------------------------------------------------------------------------
# Applying the filters
# ---------------------------------------------------------------------------

@dataclass
class Selection:
    """What the user chose. An empty list for a dimension means "all values"."""
    start: str | None
    end: str | None
    values: dict[str, list[str]] = field(default_factory=dict)


@dataclass
class Result:
    """Rows of the selection, or an error message (then rows is empty)."""
    rows: pd.DataFrame
    error: str | None = None


def validate_range(start: str | None, end: str | None, months: list[str]) -> str | None:
    """None when the range is usable, else a message for the user (never raises)."""
    if not months:
        return "There is no monthly data to filter yet."
    if not start or not end:
        return "Choose both a first and a last month."
    unknown = [m for m in (start, end) if m not in months]
    if unknown:
        return (f"Month {unknown[0]} is not in the data, which covers {months[0]} to "
                f"{months[-1]}.")
    if start > end:
        return (f"The first month ({start}) is after the last month ({end}). "
                "Swap them to see data.")
    return None


def apply_filters(cube: pd.DataFrame, selection: Selection) -> Result:
    """Rows of the cube inside the month range and matching every chosen value.

    Within a dimension, values are OR-ed; between dimensions, AND-ed. NOT_RECORDED
    matches rows where that dimension is null. A value not in the data simply
    matches nothing (Result.rows is empty, no error).
    """
    error = validate_range(selection.start, selection.end, month_options(cube))
    if error:
        return Result(cube.iloc[0:0], error)
    months = [m for m in month_options(cube) if selection.start <= m <= selection.end]
    mask = cube["year_month"].isin(months)  # a row without a month is never in range
    for dimension, chosen in (selection.values or {}).items():
        if not chosen or dimension not in cube:
            continue  # empty list = all values
        column = cube[dimension]
        named = [v for v in chosen if v != NOT_RECORDED]
        match = column.isin(named)
        if NOT_RECORDED in chosen:
            match = match | column.isna()
        mask &= match.to_numpy()
    return Result(cube[mask.to_numpy()])


# ---------------------------------------------------------------------------
# Measures
# ---------------------------------------------------------------------------

def _sums(rows: pd.DataFrame) -> dict[str, int]:
    return {m: int(rows[m].sum()) if m in rows and len(rows) else 0 for m in MEASURES}


def _final(sums: dict[str, int]) -> int:
    return sum(sums[c] for c in FINAL_RESPONSES)


def kpis(rows: pd.DataFrame, min_group: int = MIN_GROUP_SIZE) -> dict:
    """Headline numbers of a selection (None = not computable or too few, R5).

        complaints
        timely_pct        timely_yes / timely_known (M10)
        relief_pct        (monetary + non-monetary relief) / final responses (M9);
                          final responses = every category except "In progress" and
                          no response, exactly as database.queries.summarize_responses
        monetary_relief_pct
        mean_lag_days     lag_sum / lag_n (M14 mean; the median cannot be summed)
        + the denominators and the counts left out of them
    """
    s = _sums(rows)
    final = _final(s)
    relief = s["resp_monetary_relief"] + s["resp_non_monetary_relief"]
    return {
        "complaints": s["complaints"],
        "timely_known": s["timely_known"],
        "timely_unknown": s["complaints"] - s["timely_known"],
        "timely_pct": _pct(s["timely_yes"], s["timely_known"]) if s["timely_known"] >= min_group
        else None,
        "final_responses": final,
        "in_progress": s[IN_PROGRESS],
        "no_response": s[NO_RESPONSE],
        "relief_pct": _pct(relief, final) if final >= min_group else None,
        "monetary_relief_pct": _pct(s["resp_monetary_relief"], final) if final >= min_group
        else None,
        "with_lag": s["lag_n"],
        "without_sent_date": s["complaints"] - s["lag_n"],
        "mean_lag_days": _ratio(s["lag_sum"], s["lag_n"]) if s["lag_n"] >= min_group else None,
    }


def month_range(start: str, end: str) -> list[str]:
    """Every "YYYY-MM" from start to end, both included (empty when reversed)."""
    if not start or not end or start > end:
        return []
    return [str(p) for p in pd.period_range(start, end, freq="M")]


def by_month(rows: pd.DataFrame, start: str, end: str,
             min_group: int = MIN_GROUP_SIZE) -> pd.DataFrame:
    """One row per month from start to end (0 complaints when a month has none):
    month, complaints, timely_pct, mean_lag_days (None below min_group, R5)."""
    columns = ["month", "complaints", "timely_known", "timely_pct", "lag_n", "mean_lag_days"]
    months = month_range(start, end)
    if not months:
        return pd.DataFrame(columns=columns)
    if rows.empty:
        grouped = pd.DataFrame(columns=["complaints", "timely_yes", "timely_known", "lag_sum",
                                        "lag_n"], dtype="int64")
    else:
        grouped = rows.groupby("year_month", observed=True)[
            ["complaints", "timely_yes", "timely_known", "lag_sum", "lag_n"]].sum()
        grouped.index = grouped.index.astype(str)
    grouped = grouped.reindex(months, fill_value=0).astype("int64")
    out = pd.DataFrame({"month": months, "complaints": grouped["complaints"].to_numpy(),
                        "timely_known": grouped["timely_known"].to_numpy(),
                        "lag_n": grouped["lag_n"].to_numpy()})
    out["timely_pct"] = [_pct(y, k) if k >= min_group else None
                         for y, k in zip(grouped["timely_yes"], grouped["timely_known"])]
    out["mean_lag_days"] = [_ratio(s, n) if n >= min_group else None
                            for s, n in zip(grouped["lag_sum"], grouped["lag_n"])]
    return out[columns]


def composition(rows: pd.DataFrame, dimension: str,
                min_group: int = MIN_GROUP_SIZE) -> tuple[pd.DataFrame, int]:
    """Complaints per value of one dimension and their share, largest first.

    Returns (table, without_value). The share's denominator is the selection's
    complaints WITH a value (R4); rows without a value are only counted. When that
    denominator is below min_group, share_pct is None for every value (R5).
    """
    columns = [dimension, "complaints", "share_pct"]
    if rows.empty or dimension not in rows:
        return pd.DataFrame(columns=columns), 0
    without = int(rows.loc[rows[dimension].isna(), "complaints"].sum())
    counts = rows.groupby(dimension, observed=True, dropna=True)["complaints"].sum()
    counts = counts[counts > 0].sort_values(ascending=False, kind="stable")
    total = int(counts.sum())
    table = pd.DataFrame({dimension: counts.index.astype(str),
                          "complaints": counts.to_numpy().astype("int64")})
    table["share_pct"] = [_pct(n, total) if total >= min_group else None
                          for n in table["complaints"]]
    return table[columns].reset_index(drop=True), without


def by_state(rows: pd.DataFrame, population: dict[str, int],
             min_group: int = MIN_GROUP_SIZE) -> tuple[pd.DataFrame, int]:
    """composition() by state + complaints per 100,000 residents (Census 2020, M6).

    per_100k is None for codes without a population (territories, military codes).
    """
    table, without = composition(rows, "state", min_group)
    table["population"] = table["state"].map(population).astype("Int64") if len(table) else []
    table["per_100k"] = [round(100_000 * n / p, 1) if pd.notna(p) and p else None
                         for n, p in zip(table["complaints"], table["population"])]
    return table, without


def responses(rows: pd.DataFrame, min_group: int = MIN_GROUP_SIZE) -> pd.DataFrame:
    """Share of each final response category (M8), in a fixed order.

    Denominator = final responses ("In progress" and no response left out, as in
    summarize_responses). Categories with 0 complaints are left out; share_pct is
    None when there are fewer than min_group final responses (R5).
    """
    s = _sums(rows)
    final = _final(s)
    table = pd.DataFrame({"response": list(FINAL_RESPONSES.values()),
                          "complaints": [s[c] for c in FINAL_RESPONSES]})
    table = table[table["complaints"] > 0].reset_index(drop=True)
    table["share_pct"] = [_pct(n, final) if final >= min_group else None
                          for n in table["complaints"]]
    return table


def range_notes(start: str, end: str, window: tuple[str, str] | None) -> list[str]:
    """Warnings about the chosen months (shown above the results).

    * months after the analysis window are incomplete (R3);
    * months before 2017-05 use the old CFPB categories (R2).
    """
    notes = []
    if window and end > window[1]:
        notes.append(
            f"The range includes months after {window[1]}, the end of the analysis window. "
            "These recent months are still incomplete (complaints are published late and "
            "companies have up to 60 days to respond), so their numbers look low and will grow.")
    if start < FIRST_NEW_FORMAT_MONTH:
        notes.append(
            f"The range includes months before {FIRST_NEW_FORMAT_MONTH}. The CFPB revised its "
            "issue and type-of-debt categories in April 2017, so older months use different "
            "names (e.g. \"Cont'd attempts collect debt not owed\") and cannot be compared "
            "category by category with later months.")
    return notes

"""Explorer - filter the complaints by month, state, issue, type of debt and channel.

Reads agg_cube_monthly (Spark's monthly cube, built by database/aggregates.py): one
row per month, state, issue, type of debt and submission channel with additive
measures, so every filter is answered by adding rows up (dashboard/explorer_logic.py).
No individual complaint is ever shown.
"""

from __future__ import annotations

import altair as alt
import pandas as pd
import streamlit as st

from dashboard import explorer_logic as logic
from dashboard.common import (hbar, last_updated, limitations, lines, load, load_cube, require,
                              show, small_group_note, table)
from database.queries import MIN_GROUP_SIZE, state_population

st.set_page_config(page_title="Explorer – Debt collection complaints", page_icon="🔎",
                   layout="wide")

st.title("Explorer: filter the complaints")
st.caption("CFPB Consumer Complaint Database, Debt collection · Choose months and categories; "
           "every number and chart below is recomputed for your selection.")

cube = load_cube()
if not require(cube, "monthly cube (agg_cube_monthly)"):
    limitations()
    st.stop()

months = logic.month_options(cube)
window = logic.default_range(cube)


def month_label(month: str) -> str:
    """'2017-05' -> 'May 2017'."""
    return f"{pd.Timestamp(month + '-01'):%b %Y}"


def pct(value, what: str = "") -> str:
    """'21.0%' or 'too few complaints' when the value is hidden (R5)."""
    return "too few complaints" if value is None or pd.isna(value) else f"{value:.1f}%{what}"


# ---------------------------------------------------------------------------
# Filters (main area, so they also work on a phone where the sidebar is hidden)
# ---------------------------------------------------------------------------
KEYS = {"start": "explorer_start", "end": "explorer_end",
        **{d: f"explorer_{d}" for d in logic.DIMENSIONS}}


def reset_filters() -> None:
    """Back to the analysis window and all categories."""
    st.session_state[KEYS["start"]], st.session_state[KEYS["end"]] = window
    for dimension in logic.DIMENSIONS:
        st.session_state[KEYS[dimension]] = []


if KEYS["start"] not in st.session_state:
    reset_filters()

with st.container(border=True):
    st.markdown("**Filters**")
    c1, c2, c3 = st.columns([2, 2, 1], vertical_alignment="bottom")
    start = c1.selectbox("From month", months, key=KEYS["start"], format_func=month_label,
                         help=f"Default: first month of the analysis window ({month_label(window[0])}).")
    end = c2.selectbox("To month", months, key=KEYS["end"], format_func=month_label,
                       help=f"Default: last month of the analysis window ({month_label(window[1])}). "
                            "Later months are incomplete.")
    c3.button("Reset filters", on_click=reset_filters, width="stretch")
    columns = st.columns(2)
    chosen = {}
    for i, (dimension, label) in enumerate(logic.DIMENSIONS.items()):
        chosen[dimension] = columns[i % 2].multiselect(
            label, logic.filter_options(cube, dimension), key=KEYS[dimension],
            placeholder="All", help=f"Leave empty for all. '{logic.NOT_RECORDED}' = complaints "
                                    f"without a {label.lower()}.")

result = logic.apply_filters(cube, logic.Selection(start, end, chosen))
if result.error:
    st.error(f"⚠️ {result.error}")
    limitations()
    st.stop()
for note in logic.range_notes(start, end, window):
    st.warning(note, icon="⚠️")

rows = result.rows
k = logic.kpis(rows)
period = f"{month_label(start)} to {month_label(end)}"
filters_text = "; ".join(f"{label}: {', '.join(chosen[d])}" for d, label in
                         logic.DIMENSIONS.items() if chosen[d]) or "all categories"
st.caption(f"Selection: complaints received {period} · {filters_text}.")
if k["complaints"] == 0:
    st.info("No complaints match these filters. Choose more months or fewer categories, "
            "or click **Reset filters**.")
    limitations()
    last_updated()
    st.stop()

# ---------------------------------------------------------------------------
# Headline numbers (definitions in the help icons)
# ---------------------------------------------------------------------------
c1, c2, c3, c4 = st.columns(4)
c1.metric("Complaints", f"{k['complaints']:,}",
          help=f"Number of published complaints received {period} that match the filters.")
c2.metric("Timely response rate", pct(k["timely_pct"]),
          help="Complaints the company answered on time ÷ complaints with a timely value "
               f"({k['timely_known']:,} here; {k['timely_unknown']:,} without a value are left "
               f"out). Hidden below {MIN_GROUP_SIZE} complaints (metrics.md M10, R5).")
c3.metric("Relief rate", pct(k["relief_pct"]),
          help="Complaints closed with monetary or non-monetary relief ÷ final responses "
               f"({k['final_responses']:,} here). 'In progress' ({k['in_progress']:,}) and "
               f"complaints with no response recorded ({k['no_response']:,}) are left out. "
               "Relief is what the company reported, not a verified outcome (M9).")
c4.metric("Mean processing lag",
          "too few complaints" if k["mean_lag_days"] is None else f"{k['mean_lag_days']:.2f} days",
          help="Average number of days from receipt by the CFPB to sending the complaint to "
               f"the company, over the {k['with_lag']:,} complaints with a sent date "
               f"({k['without_sent_date']:,} without one are left out). This is CFPB routing "
               "time, not the time the company took to resolve the complaint. Only the mean "
               "can be computed for a filter: the median needs every single complaint (M14).")
st.caption("The median processing lag cannot be rebuilt from monthly totals, so the Explorer "
           "shows the mean; the median for the whole window is on the Volume, channel and "
           "lag page.")

# ---------------------------------------------------------------------------
# 1. Over time
# ---------------------------------------------------------------------------
st.divider()
st.subheader("Complaints over time")
measure = st.radio("Measure", ["Number of complaints", "Timely response rate (%)",
                               "Mean processing lag (days)"], horizontal=True,
                   help=f"Rates and the mean lag are left out for months with fewer than "
                        f"{MIN_GROUP_SIZE} complaints in the denominator (R5).")
series = logic.by_month(rows, start, end)
series["date"] = pd.to_datetime(series["month"] + "-01")
column, y_title, fmt, zero = {
    "Number of complaints": ("complaints", "Complaints per month", ",.0f", True),
    "Timely response rate (%)": ("timely_pct", "Timely responses (%)", ".1f", False),
    "Mean processing lag (days)": ("mean_lag_days", "Mean processing lag (days)", ".1f", True),
}[measure]
short = len(series) <= 24
chart = lines(series.dropna(subset=[column]), "date", column, None, y_title, fmt=fmt,
              zero=zero, x_format="%b %Y" if short else "%Y",
              x_ticks="month" if short else "year",
              tooltip=[alt.Tooltip("month", title="Month"),
                       alt.Tooltip("complaints", title="Complaints", format=","),
                       alt.Tooltip("timely_pct", title="Timely %", format=".1f"),
                       alt.Tooltip("mean_lag_days", title="Mean lag (days)", format=".2f")])
if series[column].notna().any():
    show(chart)
else:
    st.info("Too few complaints in every month to show this measure.")
denominators = {"complaints": "count of complaints, no denominator",
                "timely_pct": "complaints with a timely value that month",
                "mean_lag_days": "complaints with a sent date that month"}
st.caption(f"By month received, {period} (denominator: {denominators[column]}). "
           f"{'The y-axis does not start at 0. ' if not zero else ''}"
           "Months after the analysis window are incomplete.")
table(series.drop(columns="date").rename(columns={
    "timely_known": "with timely value", "timely_pct": "timely %",
    "lag_n": "with sent date", "mean_lag_days": "mean lag (days)"}),
    file_name="explorer_by_month.csv")
limitations()


def composition_chart(dimension: str, label: str, file_name: str, note: str = "") -> None:
    """Share of the selection's complaints per value of one dimension (count if too few)."""
    data, without = logic.composition(rows, dimension)
    if data.empty:
        st.info(f"No complaint in this selection has a recorded {label.lower()}.")
        return
    with_value = int(data["complaints"].sum())
    tooltip = [alt.Tooltip(dimension, title=label),
               alt.Tooltip("complaints", title="Complaints", format=","),
               alt.Tooltip("share_pct", title="Share %", format=".1f")]
    if data["share_pct"].notna().any():
        show(hbar(data, "share_pct", dimension, "Share of complaints (%)", tooltip, fmt=".0f"))
        st.caption(f"Share of complaints with a recorded {label.lower()}, received {period} "
                   f"(denominator: {with_value:,} complaints). No {label.lower()} recorded: "
                   f"{without:,}, left out. {note}".strip())
    else:
        show(hbar(data, "complaints", dimension, "Number of complaints", tooltip))
        st.caption(f"Only {with_value:,} complaints with a recorded {label.lower()}: fewer than "
                   f"{MIN_GROUP_SIZE}, so counts are shown instead of shares (R5). {note}".strip())
    table(data.rename(columns={dimension: label.lower(), "share_pct": "share %"}),
          file_name=file_name)


# ---------------------------------------------------------------------------
# 2. Issue composition
# ---------------------------------------------------------------------------
st.divider()
st.subheader("What the complaints are about (issue)")
composition_chart("issue", "Issue", "explorer_issues.csv",
                  "Months before May 2017 use older issue names." if start < "2017-05" else "")
limitations()

# ---------------------------------------------------------------------------
# 3. Geographic comparison
# ---------------------------------------------------------------------------
st.divider()
st.subheader("Where the complaints come from (state)")
states, no_state = logic.by_state(rows, state_population())
if states.empty:
    st.info("No complaint in this selection has a state.")
else:
    left, right = st.columns([2, 1])
    view = left.radio("Measure", ["Per 100,000 residents", "Number of complaints"],
                      horizontal=True, key="explorer_state_measure",
                      help="Per 100,000 residents uses the 2020 Census population (50 states "
                           "+ DC); territories and military codes appear in counts only.")
    data = states.dropna(subset=["per_100k"]) if view == "Per 100,000 residents" else states
    if data.empty:
        st.info("No state with population data in this selection.")
    else:
        top_n = right.slider("States shown", 1, len(data), min(15, len(data)),
                             key="explorer_states_shown") if len(data) > 1 else 1
        tooltip = [alt.Tooltip("state", title="State"),
                   alt.Tooltip("complaints", title="Complaints", format=","),
                   alt.Tooltip("per_100k", title="Per 100,000", format=",.1f"),
                   alt.Tooltip("share_pct", title="Share %", format=".1f")]
        if view == "Per 100,000 residents":
            show(hbar(data.nlargest(top_n, "per_100k"), "per_100k", "state",
                      "Complaints per 100,000 residents", tooltip))
            st.caption(f"Top {top_n} of {len(data)} states + DC by complaints per 100,000 "
                       f"residents, received {period} (denominator: 2020 Census resident "
                       f"population). Without a state: {no_state:,}.")
        else:
            show(hbar(data.nlargest(top_n, "complaints"), "complaints", "state",
                      "Number of complaints", tooltip))
            st.caption(f"Top {top_n} of {len(data)} state codes by number of complaints, "
                       f"received {period}. Without a state: {no_state:,}. Large states lead "
                       "in raw counts; per-capita rates compare states of different size.")
    table(states.rename(columns={"share_pct": "share %", "population": "population (2020)",
                                 "per_100k": "per 100,000"}),
          file_name="explorer_states.csv", label="Show all states as table")
limitations()

# ---------------------------------------------------------------------------
# 4. Submission channel
# ---------------------------------------------------------------------------
st.divider()
st.subheader("How the complaints reached the CFPB (submission channel)")
composition_chart("submitted_via", "Submission channel", "explorer_channels.csv",
                  "The channel is how the complaint reached the CFPB, not a consumer "
                  "preference.")
limitations()

# ---------------------------------------------------------------------------
# 5. Company responses
# ---------------------------------------------------------------------------
st.divider()
st.subheader("How the complaints were closed (company response)")
answers = logic.responses(rows)
if answers.empty:
    st.info("No complaint in this selection has a final response yet.")
else:
    tooltip = [alt.Tooltip("response", title="Response"),
               alt.Tooltip("complaints", title="Complaints", format=","),
               alt.Tooltip("share_pct", title="Share %", format=".1f")]
    if answers["share_pct"].notna().any():
        show(hbar(answers, "share_pct", "response", "Share of final responses (%)", tooltip,
                  fmt=".0f"))
        st.caption(f"Share of {k['final_responses']:,} final responses, received {period}. "
                   f"Left out: 'In progress' {k['in_progress']:,}, no response recorded "
                   f"{k['no_response']:,}.")
    else:
        show(hbar(answers, "complaints", "response", "Number of complaints", tooltip))
        st.caption(f"Only {k['final_responses']:,} final responses: fewer than "
                   f"{MIN_GROUP_SIZE}, so counts are shown instead of shares (R5).")
    table(answers.rename(columns={"share_pct": "share %"}), file_name="explorer_responses.csv")
small_group_note()
limitations("Response categories are as reported by the company, not verified outcomes.")

# ---------------------------------------------------------------------------
# Limitations and freshness
# ---------------------------------------------------------------------------
st.divider()
st.markdown("**About these numbers**")
st.caption(
    "Every number is added up from the monthly cube that Spark builds from the curated "
    "layer (one row per month, state, issue, type of debt and channel); no single complaint "
    "is shown. Complaints are published by the CFPB without verification and consumers "
    "choose whether to complain, so counts do not measure company quality, market share or "
    "how common a problem is. Recent months are incomplete. Complaints without a value for "
    "a category are counted apart and never enter its shares.")
overview = load("agg_overview")
if not overview.empty and "complaints_in_window" in overview:
    in_window = int(cube.loc[cube["in_window"], "complaints"].sum())
    expected = int(overview["complaints_in_window"].iloc[0])
    status = "✅ matches" if in_window == expected else "⚠️ differs from"
    st.caption(f"Check: the cube holds {in_window:,} complaints in the analysis window; this "
               f"{status} the {expected:,} counted in MongoDB.")
last_updated()

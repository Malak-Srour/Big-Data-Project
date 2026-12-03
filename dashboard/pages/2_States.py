"""Regional (state) variation - Q4 and Q5 (docs/questions.md section B).

Reads agg_state (Q4) and agg_state_issue_mix (Q5), built by database/aggregates.py.
"""

from __future__ import annotations

import altair as alt
import streamlit as st

from dashboard.common import (dataframe, diverging, hbar, last_updated, limitations, load, page_header,
                              require, show, small_group_note, table, top_n_slider, window_text)

st.set_page_config(page_title="States – Debt collection complaints", page_icon="🗺️",
                   layout="wide")

states = load("agg_state", sort=[("complaints", -1)])
page_header("Regional variation by state", "Q4–Q5", states)
if not require(states, "state aggregates"):
    st.stop()

window = window_text(states)
known = states[states["state"].notna()]
per_capita = known[known["per_100k"].notna()]
no_state = int(states.loc[states["state"].isna(), "complaints"].sum())

c1, c2, c3 = st.columns(3)
c1.metric("Complaints with a state", f"{int(known['complaints'].sum()):,}")
c2.metric("States + DC with population data", f"{len(per_capita)}")
c3.metric("Complaints without a state", f"{no_state:,}",
          help="Reported separately and left out of every share (metrics.md R4).")

# ---------------------------------------------------------------------------
# Q4 - volume by state, absolute or per 100,000 residents
# ---------------------------------------------------------------------------
st.subheader("Q4 · How do complaint volumes vary by state?")
left, right = st.columns([2, 1])
measure = left.radio(
    "Measure", ["Per 100,000 residents", "Number of complaints"], horizontal=True,
    help="Per-capita uses the 2020 Census resident population (50 states + DC). "
         "Territories and military codes appear in counts only.",
)
rows = per_capita if measure == "Per 100,000 residents" else known
top_n = top_n_slider(right, "States shown", len(rows), 20)

if measure == "Per 100,000 residents":
    data = rows.nlargest(top_n, "per_100k")
    st.caption(f"Top {top_n} of {len(rows)} states + DC by complaints per 100,000 residents, "
               f"received {window} (denominator: 2020 Census resident population).")
    chart = hbar(data, "per_100k", "state", "Complaints per 100,000 residents",
                 tooltip=[alt.Tooltip("state", title="State"),
                          alt.Tooltip("per_100k", title="Per 100,000", format=",.1f"),
                          alt.Tooltip("complaints", title="Complaints", format=","),
                          alt.Tooltip("population", title="Population (2020)", format=",")])
else:
    data = rows.nlargest(top_n, "complaints")
    st.caption(f"Top {top_n} of {len(rows)} state codes by number of complaints, received "
               f"{window} (counts include territories and military codes).")
    chart = hbar(data, "complaints", "state", "Number of complaints",
                 tooltip=[alt.Tooltip("state", title="State"),
                          alt.Tooltip("complaints", title="Complaints", format=","),
                          alt.Tooltip("per_100k", title="Per 100,000", format=",.1f")])
show(chart)
st.caption("Large states lead in raw counts; per-capita rates make states of different size "
           "comparable. Rates describe published complaints, not the size of a problem.")
table(known[["state", "complaints", "population", "per_100k"]]
      .rename(columns={"population": "population (2020)", "per_100k": "per 100,000"}),
      file_name="complaints_by_state.csv", label="Show all states as table")
limitations()

# ---------------------------------------------------------------------------
# Q5 - issue mix of one state vs the national mix
# ---------------------------------------------------------------------------
st.divider()
st.subheader("Q5 · In which states does the issue mix differ most from the national mix?")
mix = load("agg_state_issue_mix")
if require(mix, "issue-mix aggregates"):
    comparable = mix[~mix["too_few"]].copy()
    comparable["abs_diff"] = comparable["diff_pp"].abs()

    # For every state its single largest gap, then the 10 states with the largest one.
    biggest = (comparable.sort_values("abs_diff", ascending=False)
               .drop_duplicates("state").head(10))
    st.markdown("**Largest gap per state** (top 10 states, percentage points vs national share)")
    st.caption(f"Complaints received {window}. Denominator: the state's complaints with an "
               "issue (state share) and all complaints with a state and an issue (national).")
    dataframe(
        biggest[["state", "issue", "state_share_pct", "national_share_pct", "diff_pp",
                 "state_complaints"]]
        .rename(columns={"state_share_pct": "state %", "national_share_pct": "national %",
                         "diff_pp": "difference (pp)", "state_complaints": "complaints"}))

    options = sorted(comparable["state"].unique())
    default = options.index(biggest["state"].iloc[0]) if len(biggest) else 0
    chosen = st.selectbox("Compare one state with the national mix", options, index=default)
    one = comparable[comparable["state"] == chosen]
    st.caption(f"Issue share in {chosen} minus the national share, in percentage points "
               f"({int(one['state_complaints'].iloc[0]):,} complaints in {chosen}).")
    show(diverging(one, "diff_pp", "issue",
                   "Difference from national share (percentage points)",
                   tooltip=[alt.Tooltip("issue", title="Issue"),
                            alt.Tooltip("state_share_pct", title=f"{chosen} share %",
                                        format=".1f"),
                            alt.Tooltip("national_share_pct", title="National share %",
                                        format=".1f"),
                            alt.Tooltip("diff_pp", title="Difference (pp)", format="+.1f"),
                            alt.Tooltip("count", title="Complaints", format=",")]))
    table(mix[["state", "issue", "state_complaints", "count", "state_share_pct",
               "national_share_pct", "diff_pp", "too_few"]]
          .rename(columns={"state_complaints": "state total", "count": "complaints",
                           "state_share_pct": "state %", "national_share_pct": "national %",
                           "diff_pp": "difference (pp)", "too_few": "too few complaints"}),
          file_name="state_issue_mix.csv", label="Show all states and issues as table")
    small_group_note()
    too_few = sorted(mix.loc[mix["too_few"], "state"].unique())
    if too_few:
        st.caption(f"Too few complaints to compare: {', '.join(too_few)}.")
    limitations("Differences describe the published complaints, not the share of residents "
                "affected.")

last_updated()

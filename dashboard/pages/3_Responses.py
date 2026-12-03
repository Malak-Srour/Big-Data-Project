"""Company response categories - Q6, Q7 and Q8 (docs/questions.md section C).

Reads agg_response (Q6, national + per state), agg_timely (Q7, overall / state / month)
and agg_response_by_issue (Q8), built by database/aggregates.py.
"Relief" is what the company reported to the CFPB, not a verified outcome.
"""

from __future__ import annotations

import altair as alt
import pandas as pd
import streamlit as st

from dashboard.common import (LABEL_FIELD, NEUTRAL, SERIES, diverging, hbar, label_axis,
                              last_updated, limitations, lines, load, page_header, require, show,
                              small_group_note, table, window_text, wrap_label)

st.set_page_config(page_title="Responses – Debt collection complaints", page_icon="📨",
                   layout="wide")

responses = load("agg_response")
page_header("How are complaints closed?", "Q6–Q8", responses)
if not require(responses, "response aggregates"):
    st.stop()

window = window_text(responses)
timely = load("agg_timely")


def pct(value) -> str:
    """'21.0%' or 'too few complaints' when the share is hidden (R5)."""
    return "too few complaints" if value is None or pd.isna(value) else f"{value:.1f}%"


# ---------------------------------------------------------------------------
# Scope: national or one state (states with too few complaints are not offered)
# ---------------------------------------------------------------------------
national = responses[responses["scope"] == "national"].iloc[0]
state_rows = responses[(responses["scope"] == "state") & ~responses["too_few"]]
scope = st.selectbox("Scope", ["National"] + sorted(state_rows["state"].tolist()),
                     help="States with fewer than 100 final responses are not offered (R5).")
row = national if scope == "National" else state_rows[state_rows["state"] == scope].iloc[0]

# Timely rate for the same scope (M10).
if scope == "National":
    timely_row = timely[timely["by"] == "overall"]
else:
    timely_row = timely[(timely["by"] == "state") & (timely["group"] == scope)]
timely_pct = timely_row["rate_pct"].iloc[0] if len(timely_row) else None

c1, c2, c3, c4 = st.columns(4)
c1.metric("Relief rate", pct(row["relief_pct"]),
          help="Closed with monetary or non-monetary relief, share of final responses (M9).")
c2.metric("Monetary relief", pct(row["monetary_relief_pct"]),
          help="Closed with monetary relief, share of final responses.")
c3.metric("Timely response rate", pct(timely_pct),
          help="Share of complaints with a timely response (M10).")
c4.metric("In progress", f"{int(row['in_progress']):,}",
          help=f"{pct(row['in_progress_pct'])} of complaints still have no final response; "
               "they are left out of the shares (M8).")
st.caption(f"{scope}, complaints received {window}. Denominator of the shares: "
           f"{int(row['final_responses']):,} final responses ('In progress' excluded).")

# ---------------------------------------------------------------------------
# Q6 - response category shares
# ---------------------------------------------------------------------------
st.subheader("Q6 · How are debt collection complaints closed?")
shares = pd.DataFrame(
    [{"response": r, "share_pct": s} for r, s in (row["shares_pct"] or {}).items()])
if shares.empty or shares["share_pct"].isna().all():
    st.info("Too few complaints to show response shares for this scope.")
else:
    shares["complaints"] = (shares["share_pct"] * row["final_responses"] / 100).round()
    show(hbar(shares, "share_pct", "response", "Share of final responses (%)", fmt=".0f",
              tooltip=[alt.Tooltip("response", title="Response"),
                       alt.Tooltip("share_pct", title="Share %", format=".1f"),
                       alt.Tooltip("complaints", title="Complaints (approx.)", format=",.0f")]))
    st.caption(f"{scope}: share of {int(row['final_responses']):,} final responses, received "
               f"{window}. 'In progress': {int(row['in_progress']):,} complaints; "
               f"no response recorded: {int(row['no_response']):,}.")
    table(shares.rename(columns={"share_pct": "share %",
                                 "complaints": "complaints (approx.)"}),
          file_name=f"response_shares_{scope.lower()}.csv")
limitations("Response categories are as reported by the company, not verified outcomes.")

# ---------------------------------------------------------------------------
# Q7 - timely response rate over time and by state
# ---------------------------------------------------------------------------
st.divider()
st.subheader("Q7 · What share of complaints get a timely response?")
overall = timely[timely["by"] == "overall"]["rate_pct"]
national_rate = float(overall.iloc[0]) if len(overall) else None

monthly = timely[timely["by"] == "month"].copy()
if require(monthly, "monthly timely-rate aggregates"):
    monthly["month"] = pd.to_datetime(monthly["group"] + "-01")
    chart = lines(monthly, "month", "rate_pct", None, "Timely responses (%)", fmt=".1f",
                  zero=False,
                  tooltip=[alt.Tooltip("group", title="Month"),
                           alt.Tooltip("rate_pct", title="Timely %", format=".1f"),
                           alt.Tooltip("timely", title="Timely", format=","),
                           alt.Tooltip("with_value", title="Complaints", format=",")])
    if national_rate is not None:  # dashed grey reference line = rate over the whole window
        chart = chart + alt.Chart(pd.DataFrame({"y": [national_rate]})).mark_rule(
            color=NEUTRAL, strokeDash=[4, 4]).encode(
            y="y:Q", tooltip=[alt.Tooltip("y:Q", title="Whole window %", format=".1f")])
    st.markdown("**Timely response rate by month** (national)")
    show(chart)
    st.caption(f"Share of complaints with a timely response, by month received, {window} "
               "(denominator: complaints with a timely value that month). Dashed line: "
               f"rate over the whole window ({pct(national_rate)}). The y-axis does not "
               "start at 0.")
    table(monthly[["group", "timely", "with_value", "rate_pct"]]
          .rename(columns={"group": "month", "with_value": "complaints",
                           "rate_pct": "timely %"}),
          file_name="timely_rate_by_month.csv")

by_state = timely[(timely["by"] == "state") & timely["group"].notna() & ~timely["too_few"]].copy()
if not by_state.empty and national_rate is not None:
    by_state["diff_pp"] = (by_state["rate_pct"] - national_rate).round(2)
    n = st.slider("States at each end", 3, 15, 8)
    ends = pd.concat([by_state.nsmallest(n, "diff_pp"), by_state.nlargest(n, "diff_pp")])
    ends = ends.drop_duplicates("group")
    st.markdown(f"**Lowest and highest {n} states**, timely rate vs national "
                f"({pct(national_rate)})")
    show(diverging(ends, "diff_pp", "group",
                   "Difference from national timely rate (percentage points)",
                   tooltip=[alt.Tooltip("group", title="State"),
                            alt.Tooltip("rate_pct", title="Timely %", format=".1f"),
                            alt.Tooltip("diff_pp", title="Difference (pp)", format="+.1f"),
                            alt.Tooltip("with_value", title="Complaints", format=",")],
                   fmt="+.1f"))
    st.caption(f"Complaints received {window}; denominator per state: its complaints with a "
               "timely value.")
    table(by_state[["group", "timely", "with_value", "rate_pct", "diff_pp"]]
          .sort_values("rate_pct")
          .rename(columns={"group": "state", "with_value": "complaints",
                           "rate_pct": "timely %", "diff_pp": "difference (pp)"}),
          file_name="timely_rate_by_state.csv", label="Show all states as table")
    small_group_note()
limitations()

# ---------------------------------------------------------------------------
# Q8 - relief per issue (monetary vs non-monetary)
# ---------------------------------------------------------------------------
st.divider()
st.subheader("Q8 · How does relief differ across issues?")
by_issue = load("agg_response_by_issue")
if require(by_issue, "response-by-issue aggregates"):
    shown = by_issue[~by_issue["too_few"]]
    # Long format: one row per issue and relief type, stacked into the total relief rate.
    relief = pd.concat([
        shown.assign(relief="Non-monetary relief", share_pct=shown["non_monetary_relief_pct"]),
        shown.assign(relief="Monetary relief", share_pct=shown["monetary_relief_pct"]),
    ])
    relief[LABEL_FIELD] = relief["issue"].map(wrap_label)  # long names on several lines
    lines_per_label = int(relief[LABEL_FIELD].str.count(r"\|").max() + 1) if len(relief) else 1
    order = [wrap_label(i) for i in shown.sort_values("relief_pct", ascending=False)["issue"]]
    kinds = ["Non-monetary relief", "Monetary relief"]
    chart = (
        alt.Chart(relief)
        .mark_bar(cornerRadiusEnd=4)
        .encode(
            x=alt.X("share_pct:Q", stack=True, title="Share of final responses (%)",
                    axis=alt.Axis(format=".0f", grid=True)),
            y=alt.Y(f"{LABEL_FIELD}:N", sort=order, title=None, axis=label_axis()),
            color=alt.Color("relief:N", title=None,
                            scale=alt.Scale(domain=kinds, range=SERIES[:2]),
                            legend=alt.Legend(orient="top")),
            order=alt.Order("relief_rank:Q"),
            tooltip=[alt.Tooltip("issue", title="Issue"),
                     alt.Tooltip("relief", title="Relief type"),
                     alt.Tooltip("share_pct", title="Share %", format=".2f"),
                     alt.Tooltip("relief_pct", title="All relief %", format=".1f"),
                     alt.Tooltip("final_responses", title="Final responses", format=",")],
        )
        .transform_calculate(relief_rank="datum.relief == 'Non-monetary relief' ? 0 : 1")
        # each bar is tall enough for its wrapped label; + room for legend and axis
        .properties(height=max(200, max(44, 16 * lines_per_label + 14) * len(shown) + 80))
    )
    show(chart)
    st.caption(f"Relief rate per issue, complaints received {window} (denominator: final "
               "responses for that issue). Monetary relief is small for every issue.")
    table(by_issue[["issue", "final_responses", "relief_pct", "non_monetary_relief_pct",
                    "monetary_relief_pct", "in_progress", "too_few"]]
          .rename(columns={"final_responses": "final responses", "relief_pct": "relief %",
                           "non_monetary_relief_pct": "non-monetary %",
                           "monetary_relief_pct": "monetary %",
                           "in_progress": "in progress", "too_few": "too few complaints"}),
          file_name="relief_by_issue.csv")
    small_group_note()
limitations("'Relief' is what the company reported to the CFPB, not a verified outcome.")

last_updated()

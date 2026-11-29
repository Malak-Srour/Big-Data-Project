"""Sub-issue breakdown - Q1, Q2 and Q3 (docs/questions.md section A).

Reads agg_issue + agg_sub_issue (Q1), agg_sub_issue_monthly (Q2) and
agg_issue_by_sub_product (Q3), built by database/aggregates.py.
"""

from __future__ import annotations

import altair as alt
import pandas as pd
import streamlit as st

from dashboard.common import (BLUE, hbar, last_updated, limitations, lines, load, page_header,
                              require, show, small_group_note, table, window_text)

st.set_page_config(page_title="Sub-issues – Debt collection complaints", page_icon="🧾",
                   layout="wide")

issues = load("agg_issue", sort=[("count", -1)])
page_header("What do consumers complain about?", "Q1–Q3", issues)
if not require(issues, "issue aggregates"):
    st.stop()

sub_issues = load("agg_sub_issue", sort=[("count", -1)])
window = window_text(issues)

# Headline numbers (the denominators are copied on every row of the aggregates).
c1, c2, c3 = st.columns(3)
c1.metric("Complaints with an issue", f"{int(issues['with_issue'].iloc[0]):,}",
          help="Denominator of the issue shares (metrics.md M1).")
c2.metric("Complaints without an issue", f"{int(issues['without_issue'].iloc[0]):,}",
          help="Reported separately, left out of the shares (metrics.md R4).")
if not sub_issues.empty:
    c3.metric("Complaints without a sub-issue", f"{int(sub_issues['without_sub_issue'].iloc[0]):,}",
              help="Left out of the sub-issue shares (metrics.md R4).")

# ---------------------------------------------------------------------------
# Q1 - issue shares and top sub-issues
# ---------------------------------------------------------------------------
st.subheader("Q1 · Which issues account for the largest share of complaints?")
st.caption(f"Share of complaints with an issue, received {window} "
           f"(denominator: {int(issues['with_issue'].iloc[0]):,} complaints).")
show(hbar(issues, "share_pct", "issue", "Share of complaints (%)", fmt=".0f",
          tooltip=[alt.Tooltip("issue", title="Issue"),
                   alt.Tooltip("share_pct", title="Share %", format=".1f"),
                   alt.Tooltip("count", title="Complaints", format=",")]))
table(issues[["issue", "count", "share_pct", "without_sub_issue"]]
      .rename(columns={"count": "complaints", "share_pct": "share %"}),
      file_name="issue_shares.csv")
limitations()

st.subheader("Q1 · Which sub-issues are the most common?")
if require(sub_issues, "sub-issue aggregates"):
    with_sub = int(sub_issues["with_sub_issue"].iloc[0])
    left, right = st.columns([2, 1])
    measure = left.radio(
        "Measure", ["Share of all complaints", "Share within its issue"], horizontal=True,
        help="Within its issue: denominator = complaints with that issue and a sub-issue.")
    top_n = right.slider("Sub-issues shown", 5, len(sub_issues), min(10, len(sub_issues)))

    # A few sub-issue names exist under two issues: add the issue so bars stay separate.
    repeated = sub_issues["sub_issue"].duplicated(keep=False)
    sub_issues["label"] = sub_issues["sub_issue"].where(
        ~repeated, sub_issues["sub_issue"] + " (" + sub_issues["issue"] + ")")
    data = sub_issues.head(top_n)

    if measure == "Share of all complaints":
        x, x_title = "share_pct", "Share of complaints with a sub-issue (%)"
        st.caption(f"Top {top_n} sub-issues, received {window} "
                   f"(denominator: {with_sub:,} complaints with a sub-issue).")
    else:
        x, x_title = "share_within_issue_pct", "Share within its issue (%)"
        st.caption(f"Top {top_n} sub-issues, received {window} (denominator: complaints with "
                   "the same issue and a sub-issue).")
    show(hbar(data, x, "label", x_title, fmt=".0f",
              tooltip=[alt.Tooltip("sub_issue", title="Sub-issue"),
                       alt.Tooltip("issue", title="Issue"),
                       alt.Tooltip("share_pct", title="Share of all %", format=".1f"),
                       alt.Tooltip("share_within_issue_pct", title="Share within issue %",
                                   format=".1f"),
                       alt.Tooltip("count", title="Complaints", format=",")]))
    table(sub_issues[["issue", "sub_issue", "count", "share_pct", "share_within_issue_pct"]]
          .rename(columns={"count": "complaints", "share_pct": "share of all %",
                           "share_within_issue_pct": "share within issue %"}),
          file_name="sub_issue_shares.csv", label="Show all sub-issues as table")
    st.caption(f"{int(sub_issues['without_sub_issue'].iloc[0]):,} complaints without a "
               "sub-issue are left out of these shares.")
    limitations()

# ---------------------------------------------------------------------------
# Q2 - monthly trend of the top 5 sub-issues
# ---------------------------------------------------------------------------
st.divider()
st.subheader("Q2 · How has the monthly volume of the top 5 sub-issues changed?")
monthly = load("agg_sub_issue_monthly", sort=[("period", 1)])
if require(monthly, "monthly sub-issue aggregates"):
    monthly["month"] = pd.to_datetime(monthly["period"] + "-01")
    # Fixed colour order: the 5 sub-issues ranked by their share over the whole window.
    order = (monthly.groupby("sub_issue")["count"].sum()
             .sort_values(ascending=False).index.tolist())
    view = st.radio("Show", ["Number of complaints", "Share of the month's complaints"],
                    horizontal=True,
                    help="The share divides by ALL complaints received that month, so overall "
                         "growth does not hide changes in the mix (metrics.md M3).")
    tooltip = [alt.Tooltip("period", title="Month"),
               alt.Tooltip("sub_issue", title="Sub-issue"),
               alt.Tooltip("count", title="Complaints", format=","),
               alt.Tooltip("share_pct", title="Share of month %", format=".1f"),
               alt.Tooltip("period_total", title="All complaints that month", format=",")]
    if view == "Number of complaints":
        chart = lines(monthly, "month", "count", "sub_issue", "Complaints per month",
                      tooltip, domain=order)
    else:
        chart = lines(monthly, "month", "share_pct", "sub_issue",
                      "Share of the month's complaints (%)", tooltip, fmt=".0f", domain=order)
    show(chart)
    st.caption(f"Complaints received {window}, by month. The window ends two months before the "
               "newest data because recent months are still incomplete (metrics.md R3).")
    table(monthly[["period", "sub_issue", "count", "period_total", "share_pct"]]
          .rename(columns={"period": "month", "count": "complaints",
                           "period_total": "all complaints that month",
                           "share_pct": "share of month %"}),
          file_name="top5_sub_issues_monthly.csv")
    limitations()

# ---------------------------------------------------------------------------
# Q3 - issue mix by type of debt (sub-product)
# ---------------------------------------------------------------------------
st.divider()
st.subheader("Q3 · Does the issue mix differ by type of debt?")
mix = load("agg_issue_by_sub_product")
if require(mix, "issue-by-type-of-debt aggregates"):
    sizes = (mix[["sub_product", "sub_product_complaints", "too_few"]].drop_duplicates()
             .sort_values("sub_product_complaints", ascending=False))
    view = st.radio("View", ["One type of debt", "All types of debt (grid)"], horizontal=True)

    if view == "One type of debt":
        size_of = dict(zip(sizes["sub_product"], sizes["sub_product_complaints"]))
        chosen = st.selectbox("Type of debt", list(size_of),
                              format_func=lambda p: f"{p} ({size_of[p]:,} complaints)")
        one = mix[mix["sub_product"] == chosen].sort_values("count", ascending=False)
        n = int(one["sub_product_complaints"].iloc[0])
        if bool(one["too_few"].iloc[0]):
            st.info(f"Too few complaints for '{chosen}' ({n:,}) to show shares.")
        else:
            st.caption(f"Issue share for '{chosen}', received {window} "
                       f"(denominator: {n:,} complaints with this type of debt).")
            show(hbar(one, "share_pct", "issue", "Share of complaints for this type of debt (%)",
                      fmt=".0f",
                      tooltip=[alt.Tooltip("issue", title="Issue"),
                               alt.Tooltip("share_pct", title="Share %", format=".1f"),
                               alt.Tooltip("count", title="Complaints", format=",")]))
    else:
        shown = mix[~mix["too_few"]]
        st.caption(f"Each cell: share of the row's complaints with that issue, received {window} "
                   "(denominator: complaints with that type of debt). Darker = larger share.")
        grid = (
            alt.Chart(shown)
            .mark_rect(cornerRadius=2)
            .encode(
                x=alt.X("issue:N", title=None, sort="-color",
                        axis=alt.Axis(labelAngle=-30, labelLimit=340, labelOverlap=False)),
                y=alt.Y("sub_product:N", title=None, sort=sizes["sub_product"].tolist(),
                        axis=alt.Axis(labelLimit=260, labelOverlap=False)),
                color=alt.Color("share_pct:Q", title="Share (%)",
                                scale=alt.Scale(range=["#eef4fc", BLUE])),
                tooltip=[alt.Tooltip("sub_product", title="Type of debt"),
                         alt.Tooltip("issue", title="Issue"),
                         alt.Tooltip("share_pct", title="Share %", format=".1f"),
                         alt.Tooltip("count", title="Complaints", format=","),
                         alt.Tooltip("sub_product_complaints", title="Type total", format=",")],
            )
            .properties(height=36 * shown["sub_product"].nunique() + 160)  # + room for x labels
        )
        show(grid)
    st.caption("'I do not know' and 'Other debt' are kept as their own types (they are large).")
    table(mix[["sub_product", "issue", "sub_product_complaints", "count", "share_pct", "too_few"]]
          .rename(columns={"sub_product": "type of debt",
                           "sub_product_complaints": "type total", "count": "complaints",
                           "share_pct": "share %", "too_few": "too few complaints"}),
          file_name="issue_mix_by_type_of_debt.csv")
    small_group_note()
    limitations()

last_updated()

"""Streamlit dashboard - Debt Collection Complaints (CFPB, Option 4). Entry point + home page.

Visualisation and delivery layer of the platform: it reads the small pre-aggregated
MongoDB collections built by database/aggregates.py (never the 1.2M-row `complaints`).

The home page (function `home` below) shows:
  * whether MongoDB is reachable (never crashes when it is down: friendly message),
  * headline numbers from agg_overview and when the data was last updated,
  * a link to the Explorer (filters on month, state, issue, type of debt, channel),
  * one key finding per section, with a link to the page that explains it,
  * a pointer to the Project scope page (what the brief required, what we added),
  * the full limitations note.
The analysis pages live in dashboard/pages/ and are listed in st.navigation at the end.
"""

from __future__ import annotations

import pandas as pd
import streamlit as st
from pymongo.errors import PyMongoError

from database import mongo_client
from dashboard.common import last_updated, load

LIMITATIONS = (
    "**Limitations.** Published complaints only; counts do not measure company quality, "
    "market share or the true prevalence of problems. Complaints are not verified by the CFPB, "
    "consumers choose whether to complain, narratives are published only with consent, "
    "and recent months are incomplete while complaints are still being processed. "
    "'Relief' is what the company reported, not a verified outcome."
)


@st.cache_data(ttl=10, show_spinner=False)
def check_mongo() -> tuple[bool, dict | None, str | None]:
    """Return (reachable, server_info, error_message). Never raises."""
    try:
        return True, mongo_client.server_info(timeout_ms=2000), None
    except PyMongoError as exc:
        return False, None, f"{type(exc).__name__}: {exc}"
    except Exception as exc:  # misconfiguration (e.g. bad env vars) must not crash the page
        return False, None, f"{type(exc).__name__}: {exc}"


def finding(title: str, text: str, page: str, label: str) -> None:
    """One bordered box: section title, one sentence, link to the page."""
    with st.container(border=True):
        st.markdown(f"**{title}**")
        st.write(text)
        st.page_link(page, label=label, icon="➡️")


def home() -> None:
    """Home page: status, headline numbers, key findings, limitations."""
    st.title("Debt Collection Complaints – CFPB (Option 4)")
    st.caption("Public Banking Complaints Data Platform · Source: CFPB Consumer Complaint "
               'Database, Product = "Debt collection"')

    # --- System status (friendly message instead of a traceback) ----------------
    with st.spinner("Checking MongoDB..."):
        ok, info, error = check_mongo()
    if not ok:
        st.error(
            "🔴 MongoDB is not reachable right now. The dashboard is running, but no data can "
            "be shown until the database is back. Try `docker compose start mongodb`, wait a "
            "few seconds, then click **Re-check connection**."
        )
        with st.expander("Technical details"):
            st.code(error or "unknown error")
        if st.button("Re-check connection"):
            check_mongo.clear()
            st.rerun()
        st.warning(LIMITATIONS, icon="⚠️")
        st.stop()
    st.caption(f"🟢 MongoDB connected: version {info['version']}, database "
               f"`{info['database']}`, {len(info['collections'])} collections.")

    overview = load("agg_overview")
    if overview.empty:
        st.info("No dashboard collections yet. Load the data, then build them with "
                "`docker compose exec pipeline python -m database.aggregates`.")
        st.warning(LIMITATIONS, icon="⚠️")
        st.stop()
    o = overview.iloc[0]

    # --- Headline numbers (single numbers -> tiles, not charts) -----------------
    first_day = pd.Timestamp(o["window_start"])
    last_day = pd.Timestamp(o["window_end"]) - pd.Timedelta(days=1)  # window_end is exclusive
    c1, c2, c3, c4, c5 = st.columns([1, 1, 1.5, 1, 1])  # the window tile needs more room
    c1.metric("Complaints in window", f"{int(o['complaints_in_window']):,}",
              help="Window used by every analysis (metrics.md R2/R3).")
    c2.metric("Complaints loaded", f"{int(o['complaints_total']):,}",
              help=f"All debt collection complaints in MongoDB, received "
                   f"{pd.Timestamp(o['oldest_date_received']).date()} to "
                   f"{pd.Timestamp(o['newest_date_received']).date()}.")
    # Short value (years only) so the tile is never cut off; full dates in the caption below.
    c3.metric("Analysis window", f"{first_day:%Y}–{last_day:%Y}",
              help=f"Complaints received {first_day.date()} to {last_day.date()}. Starts May "
                   "2017 (revised CFPB categories); ends two months before the newest "
                   "complaint because recent months are incomplete.")
    c4.metric("States and territories", f"{int(o['states'])}",
              help="Distinct state codes in the window: 50 states, DC, territories and "
                   "military codes.")
    c5.metric("Companies", f"{int(o['companies']):,}",
              help="Companies with at least one published complaint in the window. Complaint "
                   "counts per company reflect size and market share, not behaviour.")
    st.caption(f"Analysis window: complaints received {first_day.date()} to {last_day.date()} "
               "(both days included). Every chart and share uses this window.")
    last_updated()

    # --- Explorer: the filterable view ------------------------------------------
    with st.container(border=True):
        st.markdown("**🔎 Explorer: filter the complaints yourself**")
        st.write("Choose a range of months and any states, issues, types of debt and "
                 "submission channels: complaints, timely rate, relief rate, processing lag, "
                 "the monthly trend, the issue mix, states, channels and responses are "
                 "recomputed for your selection.")
        st.page_link("pages/0_Explorer.py", label="Open Explorer", icon="➡️")

    # --- Key findings: one per section, computed from the aggregates ------------
    st.subheader("Key findings")
    issues = load("agg_issue", sort=[("count", -1)])
    sub_issues = load("agg_sub_issue", sort=[("count", -1)])
    states = load("agg_state")
    responses = load("agg_response", {"scope": "national"})
    timely = load("agg_timely", {"by": "overall"})
    quality = load("quality_reports", sort=[("run_id", -1)])
    yearly = load("agg_yearly", sort=[("year", 1)])
    channels = load("agg_channel", sort=[("count", -1)])
    lag = load("agg_lag")

    left, right = st.columns(2)
    with left:
        if not issues.empty and not sub_issues.empty:
            top, sub = issues.iloc[0], sub_issues.iloc[0]
            text = (f"'{top['issue']}' is the largest issue ({top['share_pct']:.1f}% of "
                    f"complaints). The most common sub-issue is '{sub['sub_issue']}' "
                    f"({sub['share_pct']:.1f}% of complaints with a sub-issue).")
        else:
            text = "Sub-issue aggregates not built yet."
        finding("A · Sub-issues (Q1–Q3)", text, "pages/1_Sub_issues.py", "Open Sub-issues")

        per_capita = states.dropna(subset=["per_100k"]) if "per_100k" in states else states
        if not per_capita.empty:
            high = per_capita.nlargest(1, "per_100k").iloc[0]
            low = per_capita.nsmallest(1, "per_100k").iloc[0]
            text = (f"Complaint rates range from {low['per_100k']:.0f} per 100,000 residents "
                    f"({low['state']}) to {high['per_100k']:.0f} ({high['state']}).")
        else:
            text = "State aggregates not built yet."
        finding("B · States (Q4–Q5)", text, "pages/2_States.py", "Open States")

    with right:
        if not responses.empty and not timely.empty:
            r, t = responses.iloc[0], timely.iloc[0]
            text = (f"{r['relief_pct']:.1f}% of final responses report relief, almost all of "
                    f"it non-monetary ({r['monetary_relief_pct']:.2f}% monetary). "
                    f"{t['rate_pct']:.1f}% of complaints get a timely response.")
        else:
            text = "Response aggregates not built yet."
        finding("C · Company responses (Q6–Q8)", text, "pages/3_Responses.py",
                "Open Responses")

        if not quality.empty:
            q = quality.iloc[0]
            status = "✅ passed" if q["passed"] else "❌ failed"
            text = (f"Latest quality gate {status}: {q['quarantine_share']:.2%} of rows "
                    f"quarantined (limit {q['max_quarantine_share']:.0%}), "
                    f"{int(q['duplicates_removed']):,} duplicates removed.")
        else:
            text = "No quality report copied to MongoDB yet."
        finding("Data quality", text, "pages/4_Data_quality.py", "Open Data quality")

    full = yearly[yearly["complete_year"]] if "complete_year" in yearly else yearly.iloc[0:0]
    if not full.empty and not channels.empty and not lag.empty:
        first, latest = full.iloc[0], full.iloc[-1]
        c, g = channels.iloc[0], lag.iloc[0]
        text = (f"Complaints per month went from {first['monthly_average']:,.0f} in "
                f"{first['year']} to {latest['monthly_average']:,.0f} in {latest['year']} "
                f"(complete years). {c['share_pct']:.1f}% arrive via {c['submitted_via']}; "
                f"{g['same_day_pct']:.1f}% are sent to the company the day they arrive "
                "(routing time, not resolution time).")
    else:
        text = "Volume, channel and lag aggregates not built yet."
    finding("Volume, channel and processing lag (CM1–CM3)", text,
            "pages/5_Volume_channel_lag.py", "Open Volume, channel and lag")

    finding("Project scope", "What the course brief required, what we did differently or "
            "have not done yet, and what the team added: one table with the place in the "
            "project and the status of every requirement.", "pages/6_Project_scope.py",
            "Open Project scope")

    st.divider()
    st.warning(LIMITATIONS, icon="⚠️")


# ---------------------------------------------------------------------------
# Navigation: the home page above + the analysis pages in dashboard/pages/.
# Listing them here (instead of relying on automatic discovery of pages/) gives the
# sidebar clear names and lets st.page_link point at each page.
# ---------------------------------------------------------------------------
st.set_page_config(page_title="Debt Collection Complaints – CFPB (Option 4)", page_icon="📊",
                   layout="wide")
navigation = st.navigation([
    st.Page(home, title="Home", icon="📊", default=True),
    st.Page("pages/0_Explorer.py", title="Explorer (filters)", icon="🔎"),
    st.Page("pages/1_Sub_issues.py", title="Sub-issues (Q1–Q3)", icon="🧾"),
    st.Page("pages/2_States.py", title="States (Q4–Q5)", icon="🗺️"),
    st.Page("pages/3_Responses.py", title="Responses (Q6–Q8)", icon="📨"),
    st.Page("pages/5_Volume_channel_lag.py", title="Volume, channel, lag (CM1–CM3)", icon="📈"),
    st.Page("pages/4_Data_quality.py", title="Data quality", icon="🧪"),
    st.Page("pages/6_Project_scope.py", title="Project scope (brief)", icon="✅"),
])
navigation.run()

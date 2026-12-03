"""Common measures - volume by month and year, submission channel, processing lag.

Reads agg_monthly (M11), agg_yearly (M12), agg_channel + agg_channel_yearly (M13),
agg_lag (M14) and agg_lag_monthly (M15), built by database/aggregates.py
(docs/questions.md CM1-CM3). Each section carries the caution of docs/metrics.md.
"""

from __future__ import annotations

import altair as alt
import pandas as pd
import streamlit as st

from dashboard.common import (SERIES, change_bars, hbar, last_updated, limitations, lines, load,
                              page_header, require, show, small_group_note, table, window_text)
from database.queries import MIN_GROUP_SIZE

st.set_page_config(page_title="Volume, channel and lag – Debt collection complaints",
                   page_icon="📈", layout="wide")

monthly = load("agg_monthly", sort=[("month", 1)])
page_header("Volume, submission channel and processing lag", "CM1–CM3", monthly)
if not require(monthly, "monthly volume aggregates"):
    limitations()
    st.stop()

window = window_text(monthly)
INCOMPLETE = ("Recent months are incomplete: complaints are published late and companies have "
              "up to 60 days to respond. The window already stops two months before the newest "
              "complaint, but a drop at the very end should still be read with care.")


def pct(value, digits: int = 1) -> str:
    return "–" if value is None or pd.isna(value) else f"{value:.{digits}f}%"


# ---------------------------------------------------------------------------
# CM1 - complaints per month and per year
# ---------------------------------------------------------------------------
st.subheader("CM1 · How many complaints arrive each month and each year?")
monthly["date"] = pd.to_datetime(monthly["month"] + "-01")
last = monthly.iloc[-1]
c1, c2, c3 = st.columns(3)
c1.metric("Complaints in the window", f"{int(monthly['complaints'].sum()):,}",
          help=f"Complaints received {window} (sum of the monthly counts).")
c2.metric(f"Latest month ({last['month']})", f"{int(last['complaints']):,}",
          delta=None if pd.isna(last["mom_change_pct"]) else f"{last['mom_change_pct']:+.1f}% vs "
                                                              "previous month",
          delta_color="off",
          help="Month-on-month change = (this month − previous month) ÷ previous month (M11).")
c3.metric("Year-on-year change (latest month)", pct(last["yoy_change_pct"]),
          help="(this month − same month one year earlier) ÷ same month one year earlier (M11).")

show(lines(monthly, "date", "complaints", None, "Complaints per month",
           tooltip=[alt.Tooltip("month", title="Month"),
                    alt.Tooltip("complaints:Q", title="Complaints", format=","),
                    alt.Tooltip("mom_change_pct:Q", title="vs previous month %", format="+.1f"),
                    alt.Tooltip("yoy_change_pct:Q", title="vs same month last year %",
                                format="+.1f")]))
st.caption(f"Complaints received per month, {window} (counts, no denominator). {INCOMPLETE}")

change = st.radio("Change", ["Year-on-year (same month one year earlier)",
                             "Month-on-month (previous month)"], horizontal=True)
column = "yoy_change_pct" if change.startswith("Year") else "mom_change_pct"
show(change_bars(monthly, "date", column, "Change (%)", fmt="+.0f",
                 tooltip=[alt.Tooltip("month", title="Month"),
                          alt.Tooltip("complaints:Q", title="Complaints", format=","),
                          alt.Tooltip(("prev_year:Q" if column.startswith("yoy") else "prev_month:Q"),
                                      title="Compared month", format=","),
                          alt.Tooltip(f"{column}:Q", title="Change %", format="+.1f")]))
st.caption(f"{change.split(' (')[0]} change in %, per month received, {window} (denominator: "
           "the compared month). Red = more complaints than the compared month, blue = fewer. "
           "The first months have no bar because the compared month is outside the window.")
table(monthly[["month", "complaints", "prev_month", "mom_change", "mom_change_pct", "prev_year",
               "yoy_change", "yoy_change_pct"]]
      .rename(columns={"prev_month": "previous month", "mom_change": "change vs previous month",
                       "mom_change_pct": "change vs previous month %",
                       "prev_year": "same month last year",
                       "yoy_change": "change vs last year",
                       "yoy_change_pct": "change vs last year %"}),
      file_name="complaints_by_month.csv")
limitations()

yearly = load("agg_yearly", sort=[("year", 1)])
if require(yearly, "yearly volume aggregates"):
    yearly["label"] = [f"{y} (partial: {m} months)" if not full else str(y)
                       for y, m, full in zip(yearly["year"], yearly["months_in_window"],
                                             yearly["complete_year"])]
    measure = st.radio("Per year", ["Monthly average", "Total"], horizontal=True,
                       help="Partial years (marked) can only be compared by their monthly "
                            "average, not by their total (M12).")
    x, title = (("monthly_average", "Average complaints per month") if measure == "Monthly average"
                else ("complaints", "Complaints in the year"))
    show(hbar(yearly, x, "label", title, sort=yearly["label"].tolist(),
              tooltip=[alt.Tooltip("year", title="Year"),
                       alt.Tooltip("complaints:Q", title="Complaints", format=","),
                       alt.Tooltip("months_in_window:Q", title="Months in window"),
                       alt.Tooltip("monthly_average:Q", title="Per month", format=",.0f"),
                       alt.Tooltip("yoy_change_pct:Q", title="Change vs previous year %",
                                   format="+.1f")]))
    st.caption(f"Complaints per calendar year, received {window}. Years marked 'partial' have "
               "fewer than 12 months in the window; the year-on-year change is only given "
               "between two complete years.")
    table(yearly[["year", "complaints", "months_in_window", "complete_year", "monthly_average",
                  "prev_year", "yoy_change", "yoy_change_pct"]]
          .rename(columns={"months_in_window": "months in window",
                           "complete_year": "complete year", "monthly_average": "per month",
                           "prev_year": "previous year", "yoy_change": "change",
                           "yoy_change_pct": "change %"}),
          file_name="complaints_by_year.csv")
    limitations("Partial years must not be compared by their totals.")

# ---------------------------------------------------------------------------
# CM2 - submission channel
# ---------------------------------------------------------------------------
st.divider()
st.subheader("CM2 · How do complaints reach the CFPB (submission channel)?")
CHANNEL_NOTE = ("The channel records how the complaint reached the CFPB (web form, phone, "
                "referral from another agency, ...). A change in the mix follows the CFPB's own "
                "intake and referral processes as much as consumer choice: it is not a change in "
                "consumer preference.")
channels = load("agg_channel", sort=[("count", -1)])
if require(channels, "submission channel aggregates"):
    with_channel = int(channels["with_channel"].iloc[0])
    without = int(channels["without_channel"].iloc[0])
    show(hbar(channels, "share_pct", "submitted_via", "Share of complaints (%)", fmt=".0f",
              tooltip=[alt.Tooltip("submitted_via", title="Channel"),
                       alt.Tooltip("share_pct:Q", title="Share %", format=".2f"),
                       alt.Tooltip("count:Q", title="Complaints", format=",")]))
    st.caption(f"Share of complaints with a channel, received {window} (denominator: "
               f"{with_channel:,} complaints). Without a channel: {without:,}, left out.")
    table(channels[["submitted_via", "count", "share_pct"]]
          .rename(columns={"submitted_via": "channel", "count": "complaints",
                           "share_pct": "share %"}), file_name="complaints_by_channel.csv")

    trend = load("agg_channel_yearly", sort=[("year", 1)])
    if require(trend, "channel-by-year aggregates"):
        # 5 colours at most: the 4 largest channels + the others added up.
        top = channels["submitted_via"].head(4).tolist()
        trend["channel"] = trend["submitted_via"].where(trend["submitted_via"].isin(top),
                                                         "Other channels")
        grouped = (trend.groupby(["year", "channel"], as_index=False)
                   .agg(count=("count", "sum"), year_with_channel=("year_with_channel", "first"),
                        complete_year=("complete_year", "first"), too_few=("too_few", "first")))
        grouped["share_pct"] = (100 * grouped["count"] / grouped["year_with_channel"]).round(2)
        grouped.loc[grouped["too_few"], "share_pct"] = None
        grouped["date"] = pd.to_datetime(grouped["year"].astype(str) + "-01-01")
        grouped["year_label"] = [str(y) if full else f"{y} (partial)"
                                 for y, full in zip(grouped["year"], grouped["complete_year"])]
        domain = [c for c in top + ["Other channels"] if c in set(grouped["channel"])]
        view = st.radio("Channels shown", ["Channels other than the largest",
                                           "All channels"], horizontal=True,
                        help="The largest channel holds most complaints; without it the small "
                             "channels are easier to read.")
        colors = SERIES[:len(domain)]  # each channel keeps its colour in both views
        if view.startswith("Channels other"):
            domain, colors = domain[1:], colors[1:]
        data = grouped[grouped["channel"].isin(domain)].dropna(subset=["share_pct"])
        st.markdown("**Channel share by year**")
        show(lines(data, "date", "share_pct", "channel", "Share of the year's complaints (%)",
                   fmt=".1f", domain=domain, colors=colors, x_title="Year received",
                   tooltip=[alt.Tooltip("year_label", title="Year"),
                            alt.Tooltip("channel", title="Channel"),
                            alt.Tooltip("share_pct:Q", title="Share %", format=".2f"),
                            alt.Tooltip("count:Q", title="Complaints", format=","),
                            alt.Tooltip("year_with_channel:Q", title="Year total", format=",")]))
        st.caption(f"Share of each year's complaints with a channel, received {window} "
                   "(denominator: that year's complaints with a channel). Shares stay comparable "
                   "for partial years. 'Other channels' adds up the smaller ones "
                   f"({', '.join(sorted(set(trend['submitted_via']) - set(top)))}).")
        table(trend[["year", "submitted_via", "count", "year_with_channel", "share_pct",
                     "complete_year", "too_few"]]
              .rename(columns={"submitted_via": "channel", "count": "complaints",
                               "year_with_channel": "year total", "share_pct": "share %",
                               "complete_year": "complete year",
                               "too_few": "too few complaints"}),
              file_name="channel_share_by_year.csv")
        small_group_note()
    st.info(CHANNEL_NOTE, icon="ℹ️")
    limitations()

# ---------------------------------------------------------------------------
# CM3 - processing lag
# ---------------------------------------------------------------------------
st.divider()
st.subheader("CM3 · How long does the CFPB take to send a complaint to the company?")
LAG_NOTE = ("The processing lag is the number of days from receipt by the CFPB to sending the "
            "complaint to the company (routing). It is NOT the time the company took to respond "
            "or to resolve the problem; for that the data only has the timely-response flag.")
lag = load("agg_lag")
if require(lag, "processing lag aggregates"):
    row = lag.iloc[0]

    def days(value) -> str:
        if value is None or pd.isna(value):
            return "too few complaints"
        return f"{value:g} day" if value == 1 else f"{value:g} days"

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Median lag", days(row["median_days"]),
              help="Half of the complaints were sent within this many days (approximate "
                   "percentile, M14).")
    c2.metric("Mean lag", days(row["mean_days"]),
              help="Average days from receipt to sending; pulled up by a few very long cases.")
    c3.metric("90th percentile", days(row["p90_days"]),
              help="90% of the complaints were sent within this many days (approximate).")
    c4.metric("Sent the same day", pct(row["same_day_pct"]),
              help="Share of complaints with a sent date that were sent the day they arrived.")
    st.caption(f"Complaints received {window} with a sent date: {int(row['with_lag']):,} "
               f"(denominator). Without a sent date: {int(row['without_sent_date']):,}, left "
               f"out. Longest lag: {days(row['max_days'])}.")

    same, one, seven = row["same_day_pct"], row["within_1_day_pct"], row["within_7_days_pct"]
    if not any(pd.isna(v) for v in (same, one, seven)):
        bands = pd.DataFrame({
            "band": ["Same day", "1 day", "2–7 days", "More than 7 days"],
            "share_pct": [same, round(one - same, 2), round(seven - one, 2), round(100 - seven, 2)],
        })
        show(hbar(bands, "share_pct", "band", "Share of complaints with a sent date (%)",
                  fmt=".0f", sort=bands["band"].tolist(),
                  tooltip=[alt.Tooltip("band", title="Lag"),
                           alt.Tooltip("share_pct:Q", title="Share %", format=".2f")]))
        st.caption(f"How long complaints received {window} waited before being sent to the "
                   f"company (denominator: {int(row['with_lag']):,} complaints with a sent date).")
        table(bands.rename(columns={"band": "lag", "share_pct": "share %"}),
              file_name="processing_lag_bands.csv")

    lag_monthly = load("agg_lag_monthly", sort=[("month", 1)])
    if require(lag_monthly, "monthly processing lag aggregates"):
        lag_monthly["date"] = pd.to_datetime(lag_monthly["month"] + "-01")
        names = {"median_days": "Median", "mean_days": "Mean", "p90_days": "90th percentile"}
        long = lag_monthly.melt(id_vars=["month", "date", "with_lag"], value_vars=list(names),
                                var_name="statistic", value_name="days").dropna(subset=["days"])
        long["statistic"] = long["statistic"].map(names)
        st.markdown("**Processing lag by month received**")
        if long.empty:
            st.info(f"No month has {MIN_GROUP_SIZE} or more complaints with a sent date, so "
                    "no monthly statistics can be shown (R5).")
        else:
            show(lines(long, "date", "days", "statistic", "Days from receipt to company",
                       fmt=".0f", domain=list(names.values()),
                       tooltip=[alt.Tooltip("month", title="Month"),
                                alt.Tooltip("statistic", title="Statistic"),
                                alt.Tooltip("days:Q", title="Days", format=".1f"),
                                alt.Tooltip("with_lag:Q", title="Complaints with a sent date",
                                            format=",")]))
        st.caption(f"Median, mean and 90th percentile of the lag per month received, {window} "
                   "(denominator: that month's complaints with a sent date; months with fewer "
                   f"than {MIN_GROUP_SIZE} have no value).")
        table(lag_monthly[["month", "complaints", "with_lag", "without_sent_date", "median_days",
                           "mean_days", "p90_days", "max_days", "same_day_pct",
                           "within_7_days_pct"]]
              .rename(columns={"with_lag": "with sent date",
                               "without_sent_date": "without sent date",
                               "median_days": "median (days)", "mean_days": "mean (days)",
                               "p90_days": "p90 (days)", "max_days": "max (days)",
                               "same_day_pct": "same day %", "within_7_days_pct": "within 7 days %"}),
              file_name="processing_lag_by_month.csv")
    st.info(LAG_NOTE, icon="ℹ️")
    limitations()

last_updated()

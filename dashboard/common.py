"""Shared helpers for the dashboard pages (MongoDB access, captions, chart styles).

Pages read only the small pre-aggregated collections built by database/aggregates.py,
never the 1.2M-row `complaints` collection, so every click stays fast.

What is in here:
    load / require          read one collection; friendly message instead of a traceback
    load_cube               the monthly cube (agg_cube_monthly) ready for the Explorer filters
    page_header, limitations, small_group_note, last_updated   captions every page needs
    hbar, lines, diverging  the three chart forms we use (magnitude, time, polarity)
    wrap_label, label_axis  category labels over several lines (readable on a phone)
    change_bars             polarity over time (month-on-month / year-on-year change)
    show, dataframe         draw a chart / a table (with a fallback when pyarrow is broken)
    table, download         "show as table" + download-as-CSV under a chart
"""

from __future__ import annotations

import altair as alt
import pandas as pd
import streamlit as st
from pymongo.errors import PyMongoError

from dashboard.explorer_logic import DIMENSIONS, MEASURES, prepare
from database import mongo_client
from database.queries import LIMITATIONS_NOTE, MIN_GROUP_SIZE

# Streamlit sends chart data and tables to the browser in Arrow format (pyarrow).
# The dashboard image now pins NumPy 2, so pyarrow works there. This check is kept as
# a safety net: if pyarrow cannot be imported (e.g. pyarrow 26 with NumPy 1.x), we
# fall back to plain JSON / HTML instead of crashing.
try:
    import pyarrow  # noqa: F401  (only checking that it works)
    ARROW_OK = True
except ImportError:
    ARROW_OK = False

# ---------------------------------------------------------------------------
# Colours (fixed palette; the order of SERIES never changes between charts)
# ---------------------------------------------------------------------------
BLUE = "#257de0"        # single-series bars / lines
ORANGE = "#f47230"      # second series
GREEN = "#00b894"       # third series
YELLOW = "#f2a600"      # fourth series
PINK = "#ee7fac"        # fifth series
SERIES = [BLUE, ORANGE, GREEN, YELLOW, PINK]
ABOVE = "#ec4647"       # diverging: above the national value
BELOW = "#257de0"       # diverging: below the national value
NEUTRAL = "#9c9c9c"     # zero line / reference line

MONGO_DOWN_MESSAGE = (
    "MongoDB is not reachable right now, so no data can be shown. "
    "Try `docker compose start mongodb`, wait a few seconds, then reload the page."
)


# ---------------------------------------------------------------------------
# MongoDB access
# ---------------------------------------------------------------------------

@st.cache_resource(show_spinner=False)
def _db():
    """One MongoDB connection for the whole app (opened lazily, 3 s timeout)."""
    return mongo_client.get_database(mongo_client.get_client(timeout_ms=3000))


@st.cache_data(ttl=300, show_spinner="Loading from MongoDB...")
def _fetch(collection: str, query: dict | None, sort: list | None) -> pd.DataFrame:
    """Read one collection into a DataFrame. Cached for 5 minutes; errors are not cached."""
    cursor = _db()[collection].find(query or {}, {"_id": 0})
    if sort:
        cursor = cursor.sort(sort)
    return pd.DataFrame(list(cursor))


def _mongo_down(exc: Exception) -> None:
    """Friendly message instead of a traceback, then the page stops."""
    st.error(f"🔴 {MONGO_DOWN_MESSAGE}")
    with st.expander("Technical details"):
        st.code(f"{type(exc).__name__}: {exc}")
    st.stop()


def load(collection: str, query: dict | None = None, sort: list | None = None) -> pd.DataFrame:
    """Read one aggregate collection. If MongoDB is down: friendly message, page stops."""
    try:
        return _fetch(collection, query, sort)
    except (PyMongoError, OSError, ValueError) as exc:  # down, unreachable, bad settings
        _mongo_down(exc)


# Only the fields the Explorer needs (not the window / built_at stamps of every row).
CUBE_FIELDS = ["year_month", *DIMENSIONS, *MEASURES, "in_window"]


@st.cache_data(ttl=3600, show_spinner="Loading the monthly cube from MongoDB (about 200,000 rows, first time only)...")
def _fetch_cube() -> pd.DataFrame:
    """agg_cube_monthly as a filter-ready frame (explorer_logic.prepare).

    Cached for 1 hour (not 5 minutes like the small collections): reading ~200,000
    documents takes several seconds, and the cube changes only once a day."""
    projection = {"_id": 0, **{f: 1 for f in CUBE_FIELDS}}
    cursor = _db()["agg_cube_monthly"].find({}, projection, batch_size=20_000)
    return prepare(pd.DataFrame(list(cursor)))


def load_cube() -> pd.DataFrame:
    """The monthly cube (~200,000 rows), cached. If MongoDB is down: friendly message, stop."""
    try:
        return _fetch_cube()
    except (PyMongoError, OSError, ValueError) as exc:
        _mongo_down(exc)


def top_n_slider(where, label: str, total: int, default: int, minimum: int = 5) -> int:
    """Slider "how many to show" from `minimum` to `total`. With `total` <= `minimum`
    there is nothing to choose (a slider with min >= max raises), so all are shown."""
    if total <= minimum:
        return total
    return where.slider(label, minimum, total, min(default, total))


def require(df: pd.DataFrame, what: str) -> bool:
    """Show a friendly message (no crash) when an aggregate is missing; True if data."""
    if df.empty:
        st.info(
            f"No {what} yet. Build the dashboard collections with "
            "`docker compose exec pipeline python -m database.aggregates`."
        )
        return False
    return True


# ---------------------------------------------------------------------------
# Captions (date range, limitations, small groups, freshness)
# ---------------------------------------------------------------------------

def window_text(df: pd.DataFrame) -> str:
    """'2017-05-01 to 2026-09-30' from the window_start / window_end (exclusive) columns."""
    start, end = df["window_start"].iloc[0], df["window_end"].iloc[0]
    last_day = (pd.Timestamp(end) - pd.Timedelta(days=1)).date()
    return f"{pd.Timestamp(start).date()} to {last_day}"


def page_header(title: str, question_ids: str, df: pd.DataFrame | None = None) -> None:
    """Page title + a caption with the questions answered and the analysis window."""
    st.title(title)
    caption = f"Questions {question_ids} · CFPB Consumer Complaint Database, Debt collection"
    if df is not None and not df.empty and "window_start" in df:
        caption += f" · Complaints received {window_text(df)}"
    st.caption(caption)


def limitations(extra: str = "") -> None:
    """The limitations note (metrics.md R6) that every chart section carries."""
    st.caption(f"⚠️ {LIMITATIONS_NOTE} {extra}".strip())


def small_group_note() -> None:
    """Small-group rule (metrics.md R5)."""
    st.caption(f"Shares are shown only for groups with at least {MIN_GROUP_SIZE} complaints; "
               "smaller groups are marked \"too few complaints\".")


def _utc(value) -> str:
    return "unknown" if pd.isna(value) else f"{pd.Timestamp(value):%Y-%m-%d %H:%M} UTC"


def _day(value) -> str:
    return "unknown" if value is None or pd.isna(value) else f"{pd.Timestamp(value):%Y-%m-%d}"


def last_updated() -> None:
    """Small caption: when MongoDB was last loaded, when the aggregates were built,
    and the newest complaint date in the data (agg_overview.newest_date_received)."""
    runs = load("load_runs", {"status": "success"}, [("finished_at", -1)])
    overview = load("agg_overview")
    loaded = runs["finished_at"].iloc[0] if "finished_at" in runs and len(runs) else None
    built = overview["built_at"].iloc[0] if "built_at" in overview and len(overview) else None
    newest = (overview["newest_date_received"].iloc[0]
              if "newest_date_received" in overview and len(overview) else None)
    st.caption(f"Data last updated: MongoDB load finished {_utc(loaded)} · "
               f"dashboard aggregates built {_utc(built)} · "
               f"newest complaint received {_day(newest)}")


# ---------------------------------------------------------------------------
# Charts. Rules: one blue for a single series (no legend), SERIES order for several
# series (legend always), red/blue around a grey zero line for above/below.
# Bars have 4px rounded ends, lines are 2px, every mark has a tooltip.
# ---------------------------------------------------------------------------

LABEL_WIDTH = 26  # characters per line of a bar label (about 150 px at the axis font)
LABEL_FIELD = "_label"  # column holding the wrapped label of a bar chart


def wrap_label(text, width: int = LABEL_WIDTH) -> str:
    """'Took or threatened to take negative or legal action' ->
    'Took or threatened to take|negative or legal action' (lines joined by "|").

    Long category names are split over several lines so that on a phone (400 px wide)
    the labels no longer take the whole width and leave no room for the bars."""
    lines_, current = [], ""
    for word in str(text).split():
        if current and len(current) + 1 + len(word) > width:
            lines_.append(current)
            current = word
        else:
            current = f"{current} {word}".strip()
    lines_.append(current)
    return "|".join(lines_)


def label_axis() -> alt.Axis:
    """Category axis that draws a wrapped label (wrap_label) on several lines."""
    return alt.Axis(labelLimit=200, labelOverlap=False, labelExpr="split(datum.label, '|')")


def with_labels(df: pd.DataFrame, y: str) -> tuple[pd.DataFrame, int]:
    """Copy of df with the wrapped labels of column y in LABEL_FIELD, and the most lines."""
    data = df.copy()
    data[LABEL_FIELD] = data[y].map(wrap_label)
    most = int(data[LABEL_FIELD].str.count(r"\|").max() + 1) if len(data) else 1
    return data, most


def hbar(df: pd.DataFrame, x: str, y: str, x_title: str, tooltip: list,
         color: str = BLUE, fmt: str = ",.0f", sort="-x", height_per_bar: int = 34) -> alt.Chart:
    """Sorted horizontal bar chart, one series (the title names it, so no legend).
    Long labels are wrapped over several lines (wrap_label)."""
    data, most = with_labels(df, y)
    if isinstance(sort, list):
        sort = [wrap_label(v) for v in sort]
    per_bar = max(height_per_bar, 16 * most + 14)
    return (
        alt.Chart(data)
        .mark_bar(color=color, cornerRadiusEnd=4)
        .encode(
            x=alt.X(f"{x}:Q", title=x_title, axis=alt.Axis(format=fmt, grid=True)),
            y=alt.Y(f"{LABEL_FIELD}:N", sort=sort, title=None, axis=label_axis()),
            tooltip=tooltip,
        )
        # Streamlit fits the axis into the height too, so add room for it (bars stay readable).
        .properties(height=max(160, per_bar * len(data) + 50))
    )


def lines(df: pd.DataFrame, x: str, y: str, series: str | None, y_title: str,
          tooltip: list, fmt: str = ",.0f", domain: list | None = None,
          zero: bool = True, x_title: str = "Month received", x_format: str = "%Y",
          x_ticks: str = "year", colors: list | None = None) -> alt.Chart:
    """Line chart over time (x is a date column). `series` = None draws one blue line;
    otherwise one line per value of `series`, coloured in SERIES order of `domain`.
    For a short range use x_format="%b %Y", x_ticks="month". `colors` overrides the
    SERIES colours (to keep a series' colour when another series is left out)."""
    if series is None:
        color = alt.value(BLUE)
    else:
        color = alt.Color(f"{series}:N", title=None,
                          scale=alt.Scale(domain=domain, range=colors or SERIES[:len(domain or [])]),
                          legend=alt.Legend(orient="bottom", columns=1, labelLimit=500))
    base = alt.Chart(df).encode(
        x=alt.X(f"{x}:T", title=x_title, axis=alt.Axis(format=x_format, tickCount=x_ticks, grid=True)),
        y=alt.Y(f"{y}:Q", title=y_title, axis=alt.Axis(format=fmt, grid=True),
                scale=alt.Scale(zero=zero)),
        color=color,
        tooltip=tooltip,
    )
    # Lines plus invisible points, so the tooltip works anywhere along the line.
    # Streamlit fits the legend inside the chart height, so each legend row gets extra
    # room; otherwise a 5-line legend squeezes the plot into a flat strip.
    legend_rows = 0 if series is None else len(domain or [])
    return (base.mark_line(strokeWidth=2) + base.mark_point(size=40, opacity=0)).properties(
        height=380 + 30 * legend_rows)


def zero_rule() -> alt.Chart:
    """Neutral vertical line at x = 0 for diverging bar charts."""
    return alt.Chart(pd.DataFrame({"x": [0]})).mark_rule(color=NEUTRAL, strokeWidth=1.5).encode(
        x="x:Q")


def diverging(df: pd.DataFrame, x: str, y: str, x_title: str, tooltip: list,
              labels: tuple[str, str] = ("Above national", "Below national"),
              fmt: str = "+.1f") -> alt.LayerChart:
    """Bars left/right of a grey zero line: red = above, blue = below (with legend)."""
    data, most = with_labels(df, y)
    data["direction"] = data[x].apply(lambda d: labels[0] if d >= 0 else labels[1])
    bars = (
        alt.Chart(data)
        .mark_bar(cornerRadiusEnd=4)
        .encode(
            x=alt.X(f"{x}:Q", title=x_title, axis=alt.Axis(format=fmt, grid=True)),
            y=alt.Y(f"{LABEL_FIELD}:N", sort=alt.EncodingSortField(x, order="descending"),
                    title=None, axis=label_axis()),
            color=alt.Color("direction:N", title=None,
                            scale=alt.Scale(domain=list(labels), range=[ABOVE, BELOW]),
                            legend=alt.Legend(orient="top")),
            tooltip=tooltip,
        )
    )
    # + room for the legend on top and the axis below, so few bars are not squeezed.
    per_bar = max(34, 16 * most + 14)
    return (bars + zero_rule()).properties(height=max(160, per_bar * len(data) + 90))


def change_bars(df: pd.DataFrame, x: str, y: str, y_title: str, tooltip: list,
                labels: tuple[str, str] = ("Increase", "Decrease"), fmt: str = "+.0f",
                x_title: str = "Month received") -> alt.LayerChart:
    """Change over time: one vertical bar per period (x is a date column), red above /
    blue below a grey zero line, with a legend. Rows where y is empty are left out."""
    data = df.dropna(subset=[y]).copy()
    data["direction"] = data[y].apply(lambda d: labels[0] if d >= 0 else labels[1])
    bars = (
        alt.Chart(data)
        .mark_bar()
        .encode(
            x=alt.X(f"{x}:T", title=x_title,
                    axis=alt.Axis(format="%Y", tickCount="year", grid=False)),
            y=alt.Y(f"{y}:Q", title=y_title, axis=alt.Axis(format=fmt, grid=True)),
            color=alt.Color("direction:N", title=None,
                            scale=alt.Scale(domain=list(labels), range=[ABOVE, BELOW]),
                            legend=alt.Legend(orient="top")),
            tooltip=tooltip,
        )
    )
    rule = alt.Chart(pd.DataFrame({"y": [0]})).mark_rule(color=NEUTRAL, strokeWidth=1.5).encode(
        y="y:Q")
    return (bars + rule).properties(height=380)


def _inline_data(spec: dict) -> dict:
    """Vega-Lite spec with the chart data written inline as JSON (no pyarrow needed).

    Altair puts the data in a top-level "datasets" block, referenced by name. Streamlit
    converts top-level data to Arrow, so we copy each dataset into the layer that uses
    it and turn a single chart into a one-layer chart (Vega-Lite draws it the same).
    """
    datasets = spec.pop("datasets", {})

    def fill(node):
        if isinstance(node, dict):
            data = node.get("data")
            if isinstance(data, dict) and data.get("name") in datasets:
                node["data"] = {"values": datasets[data["name"]]}
            for value in node.values():
                fill(value)
        elif isinstance(node, list):
            for value in node:
                fill(value)

    fill(spec)
    if "layer" not in spec:  # single chart -> one layer holding its data, mark and encoding
        spec["layer"] = [{k: spec.pop(k) for k in ("data", "mark", "encoding", "transform")
                          if k in spec}]
    top_data = spec.pop("data", None)
    if top_data is not None:  # data shared by all layers -> give each layer its own copy
        for layer in spec["layer"]:
            layer.setdefault("data", top_data)
    return spec


def show(chart) -> None:
    """Draw an Altair chart at full width."""
    if ARROW_OK:
        st.altair_chart(chart, width="stretch")
    else:
        st.vega_lite_chart(_inline_data(chart.to_dict()), width="stretch")


def dataframe(df: pd.DataFrame) -> None:
    """Show a table: interactive st.dataframe, or a plain HTML table without pyarrow."""
    if ARROW_OK:
        st.dataframe(df, hide_index=True, width="stretch")
        return
    html = df.to_html(index=False, na_rep="–", border=0, justify="left",
                      float_format=lambda v: f"{v:,.2f}",
                      formatters={c: "{:,}".format for c in df.select_dtypes("int").columns})
    st.markdown(f'<div style="max-height:420px;overflow:auto">{html}</div>',
                unsafe_allow_html=True)


def table(df: pd.DataFrame, file_name: str | None = None, label: str = "Show as table") -> None:
    """The data behind a chart, in an expander, with a download-as-CSV button."""
    with st.expander(label):
        dataframe(df)
        if file_name:
            download(df, file_name)


def download(df: pd.DataFrame, file_name: str) -> None:
    """Download-as-CSV button for one table."""
    st.download_button("⬇️ Download as CSV", df.to_csv(index=False).encode("utf-8"),
                       file_name=file_name, mime="text/csv", key=f"dl_{file_name}")

"""Data quality - how many rows survive each layer of the pipeline.

Reads quality_reports (the Spark data-quality reports, copied from MinIO by
database/aggregates.py), load_runs (MongoDB load history), agg_overview and
raw_manifest (list of the files in the MinIO raw layer, also built by
database/aggregates.py; the page shows a message while it does not exist yet).
"""

from __future__ import annotations

import altair as alt
import pandas as pd
import streamlit as st

from dashboard.common import dataframe, download, hbar, last_updated, limitations, load, require, show, table

st.set_page_config(page_title="Data quality – Debt collection complaints", page_icon="🧪",
                   layout="wide")

st.title("Data quality")
st.caption("Spark data-quality report of the latest run (raw → curated layer) and the "
           "MongoDB load history. All complaints, no analysis window.")


def raw_layer_files() -> None:
    """Raw layer files (raw_manifest, a list of the objects under MinIO raw/).

    Shown even when there is no quality report yet: the raw files exist before
    the first Spark run."""
    st.subheader("Raw layer files")
    raw = load("raw_manifest", sort=[("last_modified", -1)])
    if raw.empty:
        st.info("The list of raw-layer files is not built yet. It is filled the next time the "
                "dashboard collections are built (`python -m database.aggregates`, the last step "
                "of `make pipeline`).")
    else:
        raw_cols = ["object", "kind", "size_mb", "last_modified", "sha256", "source", "run_id",
                    "source_etag", "source_last_modified"]
        raw = raw.assign(size_mb=(raw["size_bytes"] / 1_000_000).round(1))
        raw = raw[[c for c in raw_cols if c in raw]]
        dataframe(raw)
        download(raw, "raw_layer_files.csv")
        st.caption("One row per file in the MinIO raw layer (bucket prefix `raw/`): the bulk "
                   "snapshots (`raw/historical/`, kept as downloaded, with the SHA-256 and HTTP "
                   "headers used for the \"nothing new\" check) and API pages (`raw/api/`). "
                   "size_mb = megabytes (1,000,000 bytes); last_modified in UTC.")


reports = load("quality_reports", sort=[("run_id", -1)])
if not require(reports, "quality reports"):
    raw_layer_files()  # still useful before the first quality report
    limitations()
    last_updated()
    st.stop()

latest = reports.iloc[0].to_dict()  # newest run first (run_id starts with the timestamp)
overview = load("agg_overview")
in_mongo = int(overview["complaints_total"].iloc[0]) if len(overview) else None

st.caption(f"Run `{latest['run_id']}` · complaints received {latest['date_received_min']} "
           f"to {latest['date_received_max']}")

# ---------------------------------------------------------------------------
# Quality gate (icon + text, not colour alone)
# ---------------------------------------------------------------------------
share, limit = latest["quarantine_share"], latest["max_quarantine_share"]
if latest["passed"]:
    st.success(f"**Quality gate passed**: {share:.2%} of rows quarantined, "
               f"limit {limit:.0%}.", icon="✅")
else:
    st.error(f"**Quality gate failed**: {share:.2%} of rows quarantined, "
             f"above the {limit:.0%} limit. The curated layer was left unchanged "
             "(previous data kept).", icon="❌")

# ---------------------------------------------------------------------------
# Rows through the layers
# ---------------------------------------------------------------------------
st.subheader("Rows through the layers")
layers = pd.DataFrame([
    {"step": "1. Raw", "rows": latest["rows_product"],
     "meaning": "rows read from the raw CSV with product = Debt collection"},
    {"step": "2. Quarantined", "rows": latest["rows_quarantined"],
     "meaning": "rows that failed a validation rule (kept apart, see reasons below)"},
    {"step": "3. Valid", "rows": latest["rows_valid"], "meaning": "raw minus quarantined"},
    {"step": "4. Duplicates", "rows": latest["duplicates_removed"],
     "meaning": "repeated complaint_id, one row kept"},
    {"step": "5. Curated", "rows": latest["rows_curated"],
     "meaning": "rows written to the curated Parquet layer"},
    {"step": "6. MongoDB", "rows": in_mongo,
     "meaning": "documents in the complaints collection"},
])
cols = st.columns(len(layers))
for col, (_, step) in zip(cols, layers.iterrows()):
    col.metric(step["step"], "–" if pd.isna(step["rows"]) else f"{int(step['rows']):,}",
               help=step["meaning"])
st.caption("Raw − quarantined = valid; valid − duplicates = curated; curated = loaded into "
           "MongoDB (the loader upserts on complaint_id).")
table(layers, file_name="rows_through_layers.csv")

left, right = st.columns(2)

# Quarantine reasons (magnitude -> sorted bars)
with left:
    st.subheader("Why rows were quarantined")
    reasons = pd.DataFrame([{"reason": r.replace("_", " "), "rows": n}
                            for r, n in (latest.get("quarantined_by_reason") or {}).items()])
    if reasons.empty:
        st.info("No quarantine reasons in this report.")
    else:
        show(hbar(reasons, "rows", "reason", "Quarantined rows",
                  tooltip=[alt.Tooltip("reason", title="Reason"),
                           alt.Tooltip("rows", title="Rows", format=",")]))
        st.caption(f"{int(latest['rows_quarantined']):,} of {int(latest['rows_product']):,} "
                   "raw rows. A row that fails two rules is counted under both.")
        table(reasons, file_name="quarantine_reasons.csv")

# Null rate per column
with right:
    st.subheader("Empty values per column")
    nulls = pd.DataFrame([{"column": c, "null_pct": 100 * r}
                          for c, r in (latest.get("null_rate") or {}).items()])
    if nulls.empty:
        st.info("No null rates in this report.")
    else:
        show(hbar(nulls, "null_pct", "column", "Rows with an empty value (%)", fmt=".0f",
                  height_per_bar=20,
                  tooltip=[alt.Tooltip("column", title="Column"),
                           alt.Tooltip("null_pct", title="Empty %", format=".2f")]))
        st.caption("Share of curated rows where the column is empty. "
                   "`consumer_disputed`, `consumer_consent_provided` and "
                   "`complaint_what_happened` are 100% empty because the CFPB retired them "
                   "from the export, so they are not used in any analysis or loaded into MongoDB. "
                   "`tags` is stored as a list (empty list when there are no tags), so it is "
                   "never empty.")
        table(nulls.sort_values("null_pct", ascending=False)
              .rename(columns={"null_pct": "empty %"}), file_name="null_rate_per_column.csv")

# ---------------------------------------------------------------------------
# History
# ---------------------------------------------------------------------------
st.divider()
st.subheader("History of quality reports")
history = pd.DataFrame({
    "run_id": reports["run_id"],
    "gate": reports["passed"].map({True: "✅ passed", False: "❌ failed"}),
    "raw rows": reports["rows_product"],
    "quarantined": reports["rows_quarantined"],
    "quarantine %": (100 * reports["quarantine_share"]).round(2),
    "duplicates removed": reports["duplicates_removed"],
    "curated": reports["rows_curated"],
    "inputs": reports["inputs"].apply(lambda d: ", ".join(d.values()) if isinstance(d, dict)
                                      else d),
})
dataframe(history)
download(history, "quality_report_history.csv")

st.subheader("History of MongoDB loads")
runs = load("load_runs", sort=[("started_at", -1)])
if require(runs, "MongoDB load runs"):
    wanted = ["started_at", "finished_at", "status", "source", "rows_read", "inserted",
              "matched", "modified", "rejected", "stale_found", "deleted", "duration_s",
              "message"]
    runs = runs[[c for c in wanted if c in runs]]
    dataframe(runs)
    download(runs, "load_runs.csv")
    st.caption("Times in UTC. inserted = new complaints, matched/modified = complaints already "
               "in MongoDB (updated), rejected = rows the loader refused, "
               "deleted = complaints removed because they are no longer in the curated layer "
               "(stale_found = how many were found).")

# ---------------------------------------------------------------------------
# Raw layer files (at the end of the page, see raw_layer_files above)
# ---------------------------------------------------------------------------
raw_layer_files()

limitations()
last_updated()

"""Project scope - what the course brief required, what we did differently, what we added.

Reads dashboard/brief_coverage.json (the same table as docs/brief_coverage.md, which is
generated from it by dashboard/brief_coverage.py). This page needs no database: it also
works when MongoDB is down.

Shown, top to bottom:
  * the honest list first: what is done differently or not done,
  * tiles: number of rows per status,
  * filters by group (Required / Optional / Extra) and by status, a text search,
  * the table (with a download-as-CSV button).
"""

from __future__ import annotations

import pandas as pd
import streamlit as st

from dashboard.brief_coverage import (GROUP_TITLES, GROUPS, HONEST_STATUSES, STATUSES, counts,
                                      load_coverage)
from dashboard.common import dataframe, download

st.set_page_config(page_title="Project scope – Debt collection complaints", page_icon="✅",
                   layout="wide")

st.title("Project scope: what was required, what we added")

try:
    data = load_coverage()
except (OSError, ValueError) as exc:  # missing or broken file: message, not a traceback
    st.error("The coverage table `dashboard/brief_coverage.json` could not be read.")
    with st.expander("Technical details"):
        st.code(f"{type(exc).__name__}: {exc}")
    st.stop()

rows = pd.DataFrame(data["rows"])
# The JSON uses Markdown backticks for file names (docs/brief_coverage.md); tables show plain text.
for column in ("section", "requirement", "where", "note"):
    rows[column] = rows[column].str.replace("`", "", regex=False)
n = counts(data["rows"])
required = rows[rows["group"] == "Required"]
st.caption(f"Every requirement of the course brief (sections 5, 8, 9, 10, 11 and 14), where it "
           f"is in the project and its status, checked against the code, the tests and the real "
           f"data on {data['checked_on']}. Same table as `docs/brief_coverage.md`. This page "
           "does not need the database.")

# --- The honest list first ---------------------------------------------------
st.subheader("Done differently or not done")
st.warning("\n".join(f"- {line}" for line in data["summary_lines"]), icon="⚠️")
honest = required[required["status"].isin(HONEST_STATUSES)][
    ["section", "requirement", "status", "note"]].rename(columns={
        "section": "Brief section", "requirement": "Requirement", "status": "Status",
        "note": "How and why"})
st.caption(f"The {len(honest)} required rows that are not done exactly as the brief asks:")
dataframe(honest)

# --- Tiles: rows per status -------------------------------------------------------
st.subheader("Rows per status")
c = st.columns(6)
c[0].metric("Required: done", n[("Required", "Done")],
            help="Done as the brief asks.")
c[1].metric("Done differently", n[("Required", "Done differently")],
            help="Done, but not exactly as the brief asks; the note says how and why.")
c[2].metric("Not done", n[("Required", "Not done")],
            help="Required by the brief and not done.")
c[3].metric("Still to write", n[("Required", "Document still to write")],
            help="A document the brief asks for that is not written yet.")
c[4].metric("Optional, done", n[("Optional", "Done")],
            help="Optional in the brief and done (state population enrichment).")
c[5].metric("Extra work", n[("Extra", "Extra")],
            help="Not asked by the brief: work the team added.")
st.caption(f"{len(required)} required rows (one row per requirement of the brief, long items "
           f"split into several rows), {n[('Optional', 'Done')]} optional, "
           f"{n[('Extra', 'Extra')]} extra.")

# --- Filters and the table --------------------------------------------------------
st.subheader("The table")
f1, f2, f3 = st.columns([1, 1.4, 1.2])
groups = f1.multiselect("Group", GROUPS, key="scope_group",
                        format_func=lambda g: GROUP_TITLES[g].split(" (")[0],
                        placeholder="All groups")
statuses = f2.multiselect("Status", STATUSES, key="scope_status", placeholder="All statuses")
search = f3.text_input("Search (requirement, place, note)", key="scope_search").strip()
st.caption("An empty filter means all.")

shown = rows
if groups:
    shown = shown[shown["group"].isin(groups)]
if statuses:
    shown = shown[shown["status"].isin(statuses)]
if search:
    text = (shown["section"] + " " + shown["requirement"] + " " + shown["where"] + " "
            + shown["note"]).str.lower()
    shown = shown[text.str.contains(search.lower(), regex=False)]

if shown.empty:
    st.info("No rows match these filters. Clear a filter to see more.")
else:
    table = shown[["group", "section", "requirement", "where", "status", "note"]].rename(
        columns={"group": "Group", "section": "Brief section / area", "requirement": "What",
                 "where": "Where it is in the project", "status": "Status", "note": "Note"})
    st.caption(f"{len(table)} of {len(rows)} rows.")
    dataframe(table)
    download(table, "brief_coverage.csv")

st.caption("Source: `dashboard/brief_coverage.json`; `docs/brief_coverage.md` is generated from "
           "it (`python -m dashboard.brief_coverage`), and a test checks that the two agree.")

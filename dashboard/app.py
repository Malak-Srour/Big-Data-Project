"""Streamlit dashboard - Debt Collection Complaints (CFPB, Option 4).

Owner: Zahraa (visualisation and delivery lead).

Current state: minimal working page that
  * shows whether MongoDB is reachable (green / red),
  * shows the limitations note that must accompany every chart,
  * never crashes when MongoDB is down (friendly message instead).

TODO(Zahraa): add pages/sections once the serving collections exist:
  - sub-issue breakdown (top sub-issues, trend over time)
  - regional variation (complaints per state, per-capita map)
  - company response categories (share of each response, timeliness)
  - filters: date range, state, sub-product
"""

from __future__ import annotations

import streamlit as st
from pymongo.errors import PyMongoError

from database import mongo_client

st.set_page_config(
    page_title="Debt Collection Complaints – CFPB (Option 4)",
    page_icon="📊",
    layout="wide",
)

st.title("Debt Collection Complaints – CFPB (Option 4)")
st.caption(
    "Public Banking Complaints Data Platform · Source: CFPB Consumer Complaint Database, "
    'Product = "Debt collection"'
)

st.warning(
    "**Limitations.** Published complaints only; counts do not measure company quality, "
    "market share or the true prevalence of problems. Complaints are not verified by the CFPB, "
    "consumers choose whether to complain, narratives are published only with consent, "
    "and recent months are incomplete while complaints are still being processed.",
    icon="⚠️",
)

st.subheader("System status")


@st.cache_data(ttl=10, show_spinner=False)
def check_mongo() -> tuple[bool, dict | None, str | None]:
    """Return (reachable, server_info, error_message). Never raises."""
    try:
        return True, mongo_client.server_info(timeout_ms=2000), None
    except PyMongoError as exc:
        return False, None, f"{type(exc).__name__}: {exc}"
    except Exception as exc:  # misconfiguration (e.g. bad env vars) must not crash the page
        return False, None, f"{type(exc).__name__}: {exc}"


if st.button("Re-check connection"):
    check_mongo.clear()

with st.spinner("Checking MongoDB..."):
    ok, info, error = check_mongo()

if ok:
    st.success(f"🟢 MongoDB connected — version {info['version']}, database `{info['database']}`")
    collections = info["collections"]
    st.write(
        f"Collections: {', '.join(f'`{c}`' for c in collections)}"
        if collections
        else "No collections loaded yet — run the pipeline to populate the serving layer."
    )
else:
    st.error(
        "🔴 MongoDB is not reachable right now. The dashboard is running, but no data can be "
        "shown until the database is back. Try `docker compose start mongodb`, wait a few "
        "seconds, then click **Re-check connection**."
    )
    with st.expander("Technical details"):
        st.code(error or "unknown error")

st.divider()
st.subheader("Analyses (coming soon)")
st.markdown(
    "- **Sub-issue breakdown** — what goes wrong most often in debt collection\n"
    "- **Regional variation** — how complaint volumes differ by state\n"
    "- **Company response categories** — how companies close complaints, and how timely they are"
)

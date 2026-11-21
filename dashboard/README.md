# dashboard/

**Purpose:** Streamlit dashboard that presents the results from MongoDB.
**Owner:** Zahraa (visualisation and delivery lead)

| File | Status | What it does |
|---|---|---|
| `app.py` | ✅ minimal | Title, MongoDB status (🟢/🔴), limitations note; shows a friendly message (no crash) if MongoDB is down |
| `Dockerfile` | ✅ | Streamlit image (built from the repo root so it can import `database/`) |

Open <http://localhost:8501> after `make up`. Code changes reload live (the folder is mounted).

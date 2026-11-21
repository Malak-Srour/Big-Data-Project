# database/

**Purpose:** the MongoDB **serving layer** – schema, loading, indexes and reusable queries.
**Owner:** Zahraa (database lead)

| File | Status | What it does |
|---|---|---|
| `mongo_client.py` | ✅ working | Builds the connection from env vars; `ping()`, `get_database()`, `server_info()` |
| `load_mongo.py` | 🚧 placeholder | Upserts curated records into `complaints` (`_id` = Complaint ID), builds aggregate collections, creates indexes |
| `queries.py` | 🚧 placeholder | One function per analytical question (see `docs/questions.md`), shared by the notebook and dashboard |

Connection settings: `MONGO_HOST`, `MONGO_PORT`, `MONGO_DB`, `MONGO_INITDB_ROOT_USERNAME`,
`MONGO_INITDB_ROOT_PASSWORD` (from `.env`). From your own machine, MongoDB is on
`localhost:${MONGO_HOST_PORT}` (default 27017).

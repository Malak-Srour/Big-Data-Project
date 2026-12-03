"""Tests for section A (Q1-Q3), the overview, the quality-report copy and the raw manifest:
database/queries.py + database/aggregates.py.

They use a separate database `cfpb_test_sub_issues` (dropped at the end) filled with
a small hand-made data set, so every expected number can be checked on paper.
Run:  docker compose exec -T pipeline pytest -v tests/test_database_sub_issues.py
"""

import io
import json
from datetime import datetime

import pytest

from database import aggregates, mongo_client, queries
from database.aggregates import build_aggregates, build_raw_manifest, copy_quality_reports
from tests.fakes import FakeMinio

TEST_DB = "cfpb_test_sub_issues"
MARCH, APRIL = datetime(2024, 3, 15), datetime(2024, 4, 10)
NOT_OWED, TACTICS = "Attempts to collect debt not owed", "Communication tactics"
NOTIFY, ELECTRONIC = "Written notification about debt", "Electronic communications"
NOT_YOURS, PAID = "Debt is not yours", "Debt was paid"
REPEATED = "Frequent or repeated messages"  # used under TWO issues, like in the real data
MEDICAL, DONT_KNOW = "Medical debt", "I do not know"
CARD, OTHER = "Credit card debt", "Other debt"

# (issue, sub_issue, sub_product, date_received, how many) - all inside the window
ROWS = [
    (NOT_OWED, NOT_YOURS, MEDICAL, MARCH, 50),
    (NOT_OWED, PAID, MEDICAL, APRIL, 50),
    (NOT_OWED, NOT_YOURS, DONT_KNOW, APRIL, 20),
    (TACTICS, REPEATED, DONT_KNOW, MARCH, 40),
    (TACTICS, REPEATED, CARD, APRIL, 15),      # credit card: 15 < 100, too few (R5)
    (NOTIFY, None, DONT_KNOW, MARCH, 20),      # no sub-issue
    (NOTIFY, None, OTHER, APRIL, 5),           # no sub-issue, other debt: too few
    (ELECTRONIC, REPEATED, DONT_KNOW, APRIL, 20),
]
# Totals by hand:
#   with an issue: 120 (not owed) + 55 (tactics) + 25 (notify) + 20 (electronic) = 220
#   + 2 complaints without issue / sub-issue / sub-product fields          = 222 in window
#   with a sub-issue: 220 - 25 = 195  ->  without a sub-issue: 25 + 2 = 27
#   March: 50 + 40 + 20 + 2 = 112      April: 50 + 20 + 15 + 5 + 20 = 110


@pytest.fixture(scope="module")
def db():
    client = mongo_client.get_client()
    client.drop_database(TEST_DB)
    database = client[TEST_DB]
    docs = []
    for issue, sub_issue, sub_product, received, n in ROWS:
        docs += [{"issue": issue, "sub_issue": sub_issue, "sub_product": sub_product,
                  "date_received": received} for _ in range(n)]
    # Two complaints where issue, sub_issue and sub_product are missing completely.
    docs += [{"date_received": MARCH} for _ in range(2)]
    # Two states and two companies inside the window (for the overview).
    for i, doc in enumerate(docs):
        doc["state"] = "TX" if i % 2 else "CA"
        doc["company"] = "Acme Collections" if i % 3 else "Beta Recovery"
    # Outside the window: before R2 start, and the newest complaint (month M, after R3 end).
    outside = {"state": "NY", "company": "Gamma Credit", "sub_product": MEDICAL}
    docs += [{**outside, "issue": NOT_OWED, "sub_issue": NOT_YOURS,
              "date_received": datetime(2017, 4, 30)} for _ in range(3)]
    docs.append({**outside, "issue": TACTICS, "sub_issue": REPEATED,
                 "date_received": datetime(2026, 11, 20)})
    for i, doc in enumerate(docs, start=1):
        doc["_id"] = i
    database[queries.COMPLAINTS].insert_many(docs)
    yield database
    client.drop_database(TEST_DB)
    client.close()


def test_top_sub_issues_totals_and_issue_shares(db):
    q1 = queries.top_sub_issues(db)
    assert (q1["complaints"], q1["with_issue"], q1["without_issue"]) == (222, 220, 2)
    assert (q1["with_sub_issue"], q1["without_sub_issue"]) == (195, 27)
    issues = q1["issues"]
    assert [r["issue"] for r in issues] == [NOT_OWED, TACTICS, NOTIFY, ELECTRONIC]
    assert issues[0]["count"] == 120 and issues[0]["share_pct"] == round(100 * 120 / 220, 2)
    assert sum(r["share_pct"] for r in issues) == pytest.approx(100, abs=0.05)
    notify = issues[2]
    assert (notify["with_sub_issue"], notify["without_sub_issue"]) == (0, 25)


def test_top_sub_issues_sub_issue_shares(db):
    rows = queries.top_sub_issues(db, limit=None)["sub_issues"]
    # One row per (issue, sub_issue) pair: "repeated messages" appears twice.
    assert [(r["issue"], r["sub_issue"], r["count"]) for r in rows] == [
        (NOT_OWED, NOT_YOURS, 70), (TACTICS, REPEATED, 55),
        (NOT_OWED, PAID, 50), (ELECTRONIC, REPEATED, 20)]
    not_yours = rows[0]
    assert not_yours["share_pct"] == round(100 * 70 / 195, 2)
    assert not_yours["share_within_issue_pct"] == round(100 * 70 / 120, 2)
    assert rows[1]["share_within_issue_pct"] == 100.0
    assert sum(r["share_pct"] for r in rows) == pytest.approx(100, abs=0.05)
    # limit cuts only the sub-issue list.
    assert len(queries.top_sub_issues(db, limit=2)["sub_issues"]) == 2


def test_sub_issue_trend_default_top_sub_issues(db):
    # Top by name: repeated messages 75 (55 + 20), not yours 70, paid 50.
    assert queries.top_sub_issue_names(db) == [REPEATED, NOT_YOURS, PAID]
    rows = queries.sub_issue_trend(db)
    assert len(rows) == 6  # 2 months x 3 sub-issues, zero counts included
    got = {(r["period"], r["sub_issue"]): r for r in rows}
    assert got[("2024-03", NOT_YOURS)]["count"] == 50
    assert got[("2024-03", NOT_YOURS)]["period_total"] == 112
    assert got[("2024-03", NOT_YOURS)]["share_pct"] == round(100 * 50 / 112, 2)
    assert got[("2024-04", REPEATED)]["count"] == 35
    assert got[("2024-03", PAID)]["count"] == 0 and got[("2024-03", PAID)]["share_pct"] == 0.0
    assert got[("2024-04", PAID)]["period_total"] == 110
    assert [r["period"] for r in rows] == sorted(r["period"] for r in rows)


def test_sub_issue_trend_chosen_sub_issue_and_year(db):
    [row] = queries.sub_issue_trend(db, [PAID], freq="year")
    assert row == {"period": "2024", "sub_issue": PAID, "count": 50,
                   "period_total": 222, "share_pct": round(100 * 50 / 222, 2)}
    with pytest.raises(ValueError):
        queries.sub_issue_trend(db, freq="week")


def test_issue_mix_by_sub_product(db):
    rows = queries.issue_mix_by_sub_product(db)
    assert len(rows) == 7  # medical 1 + don't know 4 + credit card 1 + other 1
    by_key = {(r["sub_product"], r["issue"]): r for r in rows}
    assert by_key[(MEDICAL, NOT_OWED)]["share_pct"] == 100.0
    dont_know = [r for r in rows if r["sub_product"] == DONT_KNOW]
    assert {r["issue"]: r["share_pct"] for r in dont_know} == {
        TACTICS: 40.0, NOT_OWED: 20.0, NOTIFY: 20.0, ELECTRONIC: 20.0}
    assert dont_know[0]["issue"] == TACTICS  # largest count first inside a sub-product
    # Small sub-products are flagged, not hidden; "Other debt" stays its own category.
    card, other = by_key[(CARD, TACTICS)], by_key[(OTHER, NOTIFY)]
    assert card["too_few"] and card["share_pct"] is None and card["count"] == 15
    assert other["too_few"] and other["sub_product_complaints"] == 5
    assert None not in {r["sub_product"] for r in rows}


def test_overview(db):
    ov = queries.overview(db)
    assert ov["window_start"] == datetime(2017, 5, 1) and ov["window_end"] == datetime(2026, 10, 1)
    assert ov["complaints_in_window"] == 222 and ov["complaints_total"] == 226
    assert ov["oldest_date_received"] == datetime(2017, 4, 30)
    assert ov["newest_date_received"] == datetime(2026, 11, 20)
    assert (ov["states"], ov["issues"], ov["companies"]) == (2, 4, 2)


def test_build_aggregates_writes_sub_issue_collections(db):
    result = build_aggregates(db)
    assert "sub_issue" not in result["skipped"] and "overview" not in result["skipped"]
    built = result["built"]
    assert built["agg_issue"] == 4 and built["agg_sub_issue"] == 4
    assert built["agg_sub_issue_monthly"] == 6 and built["agg_issue_by_sub_product"] == 7
    assert built["agg_overview"] == 1
    issue = db["agg_issue"].find_one({"issue": NOT_OWED})
    assert issue["count"] == 120 and (issue["with_issue"], issue["without_issue"]) == (220, 2)
    sub = db["agg_sub_issue"].find_one({"issue": ELECTRONIC})
    assert sub["without_sub_issue"] == 27 and sub["window_end"] == datetime(2026, 10, 1)
    assert db["agg_overview"].find_one()["complaints_in_window"] == 222
    # Rebuilding replaces the collections instead of adding duplicates.
    build_aggregates(db)
    assert db["agg_sub_issue_monthly"].count_documents({}) == 6


# ---------------------------------------------------------------------------
# Quality reports: MinIO quality/ -> MongoDB quality_reports
# ---------------------------------------------------------------------------

def _put(fake, name, data: bytes):
    fake.put_object("cfpb", name, io.BytesIO(data), len(data))


def test_copy_quality_reports_from_minio(db, monkeypatch):
    monkeypatch.setenv("MINIO_BUCKET", "cfpb")
    fake = FakeMinio()
    fake.make_bucket("cfpb")
    _put(fake, "quality/.keep", b"")  # not a report: ignored
    _put(fake, "quality/run_id=run1.json", json.dumps({"run_id": "run1", "rows_curated": 10}).encode())
    _put(fake, "quality/run_id=run2.json", json.dumps({"run_id": "run2", "rows_curated": 12}).encode())
    _put(fake, "state/high_water_mark.json", b"{}")  # other prefix: ignored
    db["quality_reports"].drop()

    assert copy_quality_reports(db, fake) == 2
    doc = db["quality_reports"].find_one({"_id": "run1"})
    assert doc["rows_curated"] == 10 and doc["object"] == "quality/run_id=run1.json"
    # Running again updates the same documents (upsert on run_id), no duplicates.
    _put(fake, "quality/run_id=run1.json", json.dumps({"run_id": "run1", "rows_curated": 11}).encode())
    assert copy_quality_reports(db, fake) == 2
    assert db["quality_reports"].count_documents({}) == 2
    assert db["quality_reports"].find_one({"_id": "run1"})["rows_curated"] == 11


class _DownMinio:
    """A MinIO client whose server cannot be reached."""

    def list_objects(self, *args, **kwargs):
        raise ConnectionRefusedError("connection refused")


def test_quality_builder_skipped_when_minio_is_down(db, monkeypatch):
    monkeypatch.setattr(aggregates.minio_client, "get_client", lambda: _DownMinio())
    result = build_aggregates(db)
    assert result["skipped"] == ["quality", "raw_manifest", "cube"]
    assert "quality_reports" not in result["built"] and "raw_manifest" not in result["built"]
    assert result["built"]["agg_overview"] == 1  # the other builders still ran


# ---------------------------------------------------------------------------
# Raw manifest: list of the objects under MinIO raw/ -> MongoDB raw_manifest
# ---------------------------------------------------------------------------

def test_raw_manifest_lists_raw_objects_with_metadata(db, monkeypatch):
    monkeypatch.setenv("MINIO_BUCKET", "cfpb")
    fake = FakeMinio()
    fake.make_bucket("cfpb")
    _put(fake, "raw/.keep", b"")  # placeholder: ignored
    zip_name = "raw/historical/ingest_date=2026-11-28/complaints.csv.zip"
    fake.put_object("cfpb", zip_name, io.BytesIO(b"zipbytes"), 8, metadata={
        "sha256": "abc123", "source": "https://example.org/complaints.csv.zip",
        "run_id": "run1", "source-etag": '"etag-1"'})
    page = "raw/api/ingest_date=2026-11-28/run_id=run2/page_00001.json"
    _put(fake, page, b'{"hits": []}')  # API pages are stored without metadata
    _put(fake, "quality/run_id=run1.json", b"{}")  # other prefix: ignored
    monkeypatch.setattr(aggregates.minio_client, "get_client", lambda: fake)
    built_at = datetime(2026, 11, 28, 12, 0)

    assert build_raw_manifest(db, None, built_at) == {"raw_manifest": 2}
    doc = db["raw_manifest"].find_one({"_id": zip_name})
    assert doc["kind"] == "historical" and doc["size_bytes"] == 8
    assert (doc["sha256"], doc["run_id"], doc["source_etag"]) == ("abc123", "run1", '"etag-1"')
    assert doc["last_modified"] is not None and doc["built_at"] == built_at
    api = db["raw_manifest"].find_one({"_id": page})
    assert api["kind"] == "api" and "sha256" not in api

    # Rebuilding replaces the list: an object deleted by retention disappears from it.
    fake.remove_object("cfpb", page)
    assert build_raw_manifest(db, None, built_at) == {"raw_manifest": 1}
    assert db["raw_manifest"].count_documents({}) == 1

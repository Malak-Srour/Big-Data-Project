"""Tests for section D (common measures M11-M15): database/queries.py + database/aggregates.py.

Monthly / yearly volume with month-on-month and year-on-year change, submission
channel, processing lag, and the monthly cube builder (Spark Parquet -> MongoDB).
They use a separate database `cfpb_test_volume` (dropped at the end) filled with a
small hand-made data set, so every expected number can be checked on paper.
Run:  docker compose exec -T pipeline pytest -v tests/test_database_volume_channel_lag.py
"""

import os
from datetime import datetime, timedelta

import pytest

from database import aggregates, mongo_client, queries
from database.aggregates import build_aggregates
from tests.fakes import FakeMinio

TEST_DB = "cfpb_test_volume"
JAN24, FEB24, JAN25 = datetime(2024, 1, 10), datetime(2024, 2, 5), datetime(2025, 1, 20)
MISSING = "missing"  # the field is not in the document at all

# (date received, submitted_via, lag in days or None = no sent date, how many,
#  derived fields stored? False = a document loaded before year_month /
#  processing_lag_days existed: the queries must compute the lag from the dates)
ROWS = [
    (JAN24, "Web", 0, 50, True),
    (JAN24, "Web", 2, 30, False),
    (JAN24, "Phone", 10, 20, True),
    (FEB24, "Web", 1, 100, True),
    (FEB24, "Referral", 30, 30, True),
    (FEB24, None, None, 10, True),
    (FEB24, MISSING, None, 10, False),
    (JAN25, "Web", 0, 60, True),
    (JAN25, "Phone", 5, 60, True),
]
# By hand (window 2017-05-01 .. 2026-10-01, end exclusive):
#   per month: Jan 2024 = 100, Feb 2024 = 150, Jan 2025 = 120 -> 370 in the window
#   channels: Web 240, Phone 80, Referral 30 (with a channel 350), without 20
#   lag: 0 x110, 1 x100, 2 x30, 5 x60, 10 x20, 30 x30 (350 with a sent date), 20 without
#        sum 1,560 -> mean 4.46; same day 110, <= 1 day 210, <= 7 days 300


def make_doc(received, channel, lag, derived) -> dict:
    doc = {"date_received": received, "state": "TX", "issue": "Communication tactics"}
    if channel != MISSING:
        doc["submitted_via"] = channel
    doc["date_sent_to_company"] = None if lag is None else received + timedelta(days=lag)
    if derived:
        doc.update(year_month=f"{received:%Y-%m}", processing_lag_days=lag)
    return doc


@pytest.fixture(scope="module")
def db():
    client = mongo_client.get_client()
    client.drop_database(TEST_DB)
    database = client[TEST_DB]
    docs = [make_doc(received, channel, lag, derived)
            for received, channel, lag, n, derived in ROWS for _ in range(n)]
    # Outside the window: before R2 start, and the newest complaint (month M, after R3 end).
    docs += [make_doc(datetime(2017, 4, 30), "Web", 0, True) for _ in range(7)]
    docs.append(make_doc(datetime(2026, 11, 20), "Phone", 40, True))
    for i, doc in enumerate(docs, start=1):
        doc["_id"] = i
    database[queries.COMPLAINTS].insert_many(docs)
    yield database
    client.drop_database(TEST_DB)
    client.close()


# --------------------------------------------------------------------------- volume (M11, M12)
def test_monthly_volume_has_every_month_and_changes(db):
    rows = queries.monthly_volume(db)
    months = [r["month"] for r in rows]
    assert months[0] == "2017-05" and months[-1] == "2026-09" and len(months) == 113  # no gaps
    by = {r["month"]: r for r in rows}
    assert sum(r["complaints"] for r in rows) == 370
    assert by["2017-05"]["prev_month"] is None and by["2017-05"]["yoy_change"] is None  # first month
    feb = by["2024-02"]
    assert (feb["complaints"], feb["prev_month"], feb["mom_change"], feb["mom_change_pct"]) == (150, 100, 50, 50.0)
    assert (feb["prev_year"], feb["yoy_change"], feb["yoy_change_pct"]) == (0, 150, None)  # no % from 0
    jan25 = by["2025-01"]
    assert (jan25["prev_year"], jan25["yoy_change"], jan25["yoy_change_pct"]) == (100, 20, 20.0)
    assert by["2024-03"]["mom_change_pct"] == -100.0
    assert by["2018-04"]["prev_year"] is None and by["2018-05"]["prev_year"] == 0  # 2017-04 is outside


def test_yearly_volume_flags_partial_years(db):
    rows = {r["year"]: r for r in queries.yearly_volume(db)}
    assert sorted(rows) == list(range(2017, 2027))
    assert (rows[2017]["months_in_window"], rows[2017]["complete_year"]) == (8, False)
    assert (rows[2026]["months_in_window"], rows[2026]["complete_year"]) == (9, False)
    assert rows[2024]["complete_year"] and rows[2024]["complaints"] == 250
    assert rows[2024]["monthly_average"] == round(250 / 12, 1)
    assert (rows[2025]["prev_year"], rows[2025]["yoy_change"], rows[2025]["yoy_change_pct"]) == (250, -130, -52.0)
    assert rows[2018]["yoy_change"] is None        # 2017 is partial: no year-on-year change
    assert rows[2026]["yoy_change"] is None        # 2026 is partial


def test_volume_with_explicit_bounds(db):
    rows = queries.monthly_volume(db, datetime(2024, 1, 1), datetime(2024, 3, 1))
    assert [(r["month"], r["complaints"], r["prev_month"]) for r in rows] == [
        ("2024-01", 100, None), ("2024-02", 150, 100)]
    years = queries.yearly_volume(db, datetime(2024, 1, 1), datetime(2025, 1, 1))
    assert [(r["year"], r["complete_year"]) for r in years] == [(2024, True)]


# --------------------------------------------------------------------------- channel (M13)
def test_complaints_by_channel_reports_nulls_apart(db):
    result = queries.complaints_by_channel(db)
    assert (result["complaints"], result["with_channel"], result["without_channel"]) == (370, 350, 20)
    shares = {r["submitted_via"]: r for r in result["channels"]}
    assert [r["submitted_via"] for r in result["channels"]] == ["Web", "Phone", "Referral"]
    assert shares["Web"]["count"] == 240 and shares["Web"]["share_pct"] == round(100 * 240 / 350, 2)
    assert sum(r["share_pct"] for r in result["channels"]) == pytest.approx(100, abs=0.05)
    assert None not in shares


def test_channel_trend_per_year(db):
    rows = {(r["year"], r["submitted_via"]): r for r in queries.channel_trend(db)}
    assert set(rows) == {(y, c) for y in (2024, 2025) for c in ("Phone", "Referral", "Web")}
    web24 = rows[(2024, "Web")]
    assert (web24["count"], web24["year_with_channel"], web24["year_without_channel"]) == (180, 230, 20)
    assert web24["share_pct"] == round(100 * 180 / 230, 2) and web24["complete_year"] is True
    assert rows[(2025, "Referral")]["count"] == 0 and rows[(2025, "Referral")]["share_pct"] == 0.0
    assert rows[(2025, "Web")]["share_pct"] == 50.0


def test_channel_trend_small_year_is_too_few(db):
    rows = queries.channel_trend(db, datetime(2017, 1, 1), datetime(2017, 12, 1))
    # only the 7 complaints of 30 Apr 2017 (outside the default window, inside this one)
    assert rows and all(r["too_few"] and r["share_pct"] is None for r in rows)


# --------------------------------------------------------------------------- processing lag (M14, M15)
def test_processing_lag_overall(db):
    lag = queries.processing_lag(db)
    assert (lag["complaints"], lag["with_lag"], lag["without_sent_date"]) == (370, 350, 20)
    assert lag["mean_days"] == round(1560 / 350, 2) and lag["max_days"] == 30
    assert lag["same_day_pct"] == round(100 * 110 / 350, 2)
    assert lag["within_1_day_pct"] == 60.0
    assert lag["within_7_days_pct"] == round(100 * 300 / 350, 2)
    assert lag["negative"] == 0 and lag["too_few"] is False
    # $percentile is approximate (t-digest): the exact values are median 1, p90 10.
    assert 0 <= lag["median_days"] <= 2 and 5 <= lag["p90_days"] <= 10


def test_processing_lag_uses_the_dates_when_the_field_is_missing(db):
    # Jan 2024 holds 30 old documents (lag 2 computed from the dates): mean (0*50 + 2*30 + 10*20) / 100
    row = {r["month"]: r for r in queries.processing_lag_trend(db)}["2024-01"]
    assert row["with_lag"] == 100 and row["mean_days"] == 2.6 and row["same_day_pct"] == 50.0


def test_processing_lag_trend_per_month(db):
    rows = queries.processing_lag_trend(db)
    assert [r["month"] for r in rows] == ["2024-01", "2024-02", "2025-01"]
    feb = rows[1]
    assert (feb["complaints"], feb["with_lag"], feb["without_sent_date"]) == (150, 130, 20)
    assert feb["mean_days"] == round(1000 / 130, 2) and feb["same_day_pct"] == 0.0
    assert feb["within_1_day_pct"] == round(100 * 100 / 130, 2)


def test_processing_lag_small_month_is_too_few(db):
    rows = queries.processing_lag_trend(db, datetime(2017, 4, 1), datetime(2017, 5, 1))
    assert len(rows) == 1 and rows[0]["with_lag"] == 7
    assert rows[0]["too_few"] and rows[0]["mean_days"] is None and rows[0]["median_days"] is None


# --------------------------------------------------------------------------- aggregates
def test_build_aggregates_writes_volume_channel_lag_collections(db):
    result = build_aggregates(db)
    built = result["built"]
    assert built["agg_monthly"] == 113 and built["agg_yearly"] == 10
    assert built["agg_channel"] == 3 and built["agg_channel_yearly"] == 6
    assert built["agg_lag"] == 1 and built["agg_lag_monthly"] == 3
    assert not {"volume", "channel", "lag"} & set(result["skipped"])
    web = db["agg_channel"].find_one({"submitted_via": "Web"})
    assert web["count"] == 240 and web["without_channel"] == 20 and web["window_end"] == datetime(2026, 10, 1)
    assert db["agg_lag"].find_one()["without_sent_date"] == 20
    assert db["agg_monthly"].find_one({"month": "2025-01"})["yoy_change"] == 20
    # Rebuilding replaces the collections instead of adding duplicates.
    build_aggregates(db)
    assert db["agg_monthly"].count_documents({}) == 113
    assert "agg_monthly__tmp" not in db.list_collection_names()


# --------------------------------------------------------------------------- monthly cube builder
CUBE_ROWS = [
    {"year_month": "2017-04", "state": "TX", "issue": "Communication tactics", "sub_product": None,
     "submitted_via": "Web", "complaints": 7, "timely_yes": 7, "timely_known": 7, "lag_sum": 0, "lag_n": 7},
    {"year_month": "2024-01", "state": "TX", "issue": "Communication tactics", "sub_product": None,
     "submitted_via": "Web", "complaints": 80, "timely_yes": 70, "timely_known": 80, "lag_sum": 60, "lag_n": 80},
    {"year_month": "2026-11", "state": None, "issue": None, "sub_product": None,
     "submitted_via": "Phone", "complaints": 1, "timely_yes": 0, "timely_known": 0, "lag_sum": 40, "lag_n": 1},
]


@pytest.fixture()
def cube_minio(monkeypatch):
    """FakeMinio with one cube Parquet object; the Spark reader is replaced by CUBE_ROWS."""
    monkeypatch.setenv("MINIO_BUCKET", "cfpb")
    monkeypatch.setattr(aggregates, "CUBE_PREFIX", "aggregates/monthly_cube/")
    fake = FakeMinio()
    fake.make_bucket("cfpb")
    import io
    fake.put_object("cfpb", "aggregates/monthly_cube/part-00000.snappy.parquet", io.BytesIO(b"x"), 1)
    fake.put_object("cfpb", "aggregates/monthly_cube/_SUCCESS", io.BytesIO(b""), 0)
    monkeypatch.setattr(aggregates.minio_client, "get_client", lambda: fake)
    paths = []

    def fake_reader(path):
        paths.append(path)
        yield from (dict(r) for r in CUBE_ROWS)
    monkeypatch.setattr(aggregates, "read_cube_rows", fake_reader)
    return paths


def test_cube_builder_loads_the_cube_with_an_index(db, cube_minio):
    window = queries.analysis_window(db)
    built_at = datetime(2026, 12, 1)
    assert aggregates.build_cube(db, window, built_at) == {"agg_cube_monthly": 3}
    assert cube_minio == ["s3a://cfpb/aggregates/monthly_cube/"]
    docs = {d["year_month"]: d for d in db["agg_cube_monthly"].find()}
    assert docs["2024-01"]["complaints"] == 80 and docs["2024-01"]["in_window"] is True
    assert docs["2017-04"]["in_window"] is False and docs["2026-11"]["in_window"] is False
    assert docs["2026-11"]["state"] is None and docs["2024-01"]["built_at"] == built_at
    assert any(v["key"] == [("year_month", 1)] for v in db["agg_cube_monthly"].index_information().values())
    assert "agg_cube_monthly__tmp" not in db.list_collection_names()
    # Rebuilding swaps the collection: no duplicates.
    aggregates.build_cube(db, window, built_at)
    assert db["agg_cube_monthly"].count_documents({}) == 3


def test_cube_builder_skipped_without_cube_or_minio(db, monkeypatch):
    monkeypatch.setenv("MINIO_BUCKET", "cfpb")
    empty = FakeMinio()
    empty.make_bucket("cfpb")
    monkeypatch.setattr(aggregates.minio_client, "get_client", lambda: empty)
    with pytest.raises(aggregates.BuilderSkipped, match="no monthly cube"):
        aggregates.build_cube(db, queries.analysis_window(db), datetime(2026, 12, 1))

    class DownMinio:
        def list_objects(self, *args, **kwargs):
            raise ConnectionRefusedError("connection refused")
    monkeypatch.setattr(aggregates.minio_client, "get_client", lambda: DownMinio())
    with pytest.raises(aggregates.BuilderSkipped, match="MinIO not reachable"):
        aggregates.build_cube(db, queries.analysis_window(db), datetime(2026, 12, 1))


def test_failed_cube_read_keeps_the_previous_collection(db, cube_minio, monkeypatch):
    window = queries.analysis_window(db)
    aggregates.build_cube(db, window, datetime(2026, 12, 1))

    def broken_reader(path):
        yield dict(CUBE_ROWS[0])
        raise RuntimeError("Spark died half-way")
    monkeypatch.setattr(aggregates, "read_cube_rows", broken_reader)
    with pytest.raises(RuntimeError, match="half-way"):
        aggregates.build_cube(db, window, datetime(2026, 12, 2))
    assert db["agg_cube_monthly"].count_documents({}) == 3   # old version still served


@pytest.mark.skipif(os.name == "nt", reason="Hadoop file writes need winutils on Windows; run in Docker")
def test_read_cube_rows_reads_spark_parquet(spark, tmp_path):
    """The real reader on a cube written by Spark (shared test session: not stopped)."""
    from processing import transform

    df = spark.createDataFrame(
        [("2024-01", "TX", "Communication tactics", None, "Web", 80, 60, 80)],
        "year_month string, state string, issue string, sub_product string, submitted_via string, "
        "complaints long, lag_sum long, lag_n long")
    assert df.columns[:5] == transform.CUBE_DIMENSIONS
    df.coalesce(1).write.parquet(str(tmp_path / "cube"))
    rows = list(aggregates.read_cube_rows(str(tmp_path / "cube")))
    assert rows == [{"year_month": "2024-01", "state": "TX", "issue": "Communication tactics",
                     "sub_product": None, "submitted_via": "Web", "complaints": 80,
                     "lag_sum": 60, "lag_n": 80}]
    assert spark.range(1).count() == 1                       # the shared session still works

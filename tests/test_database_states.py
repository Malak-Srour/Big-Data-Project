"""Tests for section B (Q4-Q5, owner Malak): database/queries.py + database/aggregates.py.

They use a separate database `cfpb_test_states` (dropped at the end) filled with a
small hand-made data set, so every expected number can be checked on paper.
Run:  docker compose exec -T pipeline pytest -v tests/test_database_states.py
"""

from datetime import datetime

import pytest

from database import mongo_client, queries
from database.aggregates import build_aggregates

TEST_DB = "cfpb_test_states"
IN_WINDOW = datetime(2024, 3, 15)

# (state, issue, how many) - all received inside the analysis window
ROWS = [
    ("TX", "Attempts to collect debt not owed", 120),
    ("TX", "Communication tactics", 30),
    ("CA", "Attempts to collect debt not owed", 50),
    ("CA", "Communication tactics", 50),
    ("WY", "Attempts to collect debt not owed", 10),   # < 100 complaints: too few (R5)
    ("PR", "Communication tactics", 3),                # territory: no population (M6)
    (None, "Attempts to collect debt not owed", 5),    # no state (M5 reports it)
]


@pytest.fixture(scope="module")
def db():
    client = mongo_client.get_client()
    client.drop_database(TEST_DB)
    database = client[TEST_DB]
    docs, next_id = [], 1
    for state, issue, n in ROWS:
        for _ in range(n):
            docs.append({"_id": next_id, "state": state, "issue": issue, "date_received": IN_WINDOW})
            next_id += 1
    # Outside the window: before R2 start, and the newest complaint (month M, after R3 end).
    docs += [{"_id": next_id + i, "state": "TX", "issue": "Communication tactics",
              "date_received": datetime(2017, 4, 30)} for i in range(7)]
    docs.append({"_id": 999_999, "state": "TX", "issue": "Communication tactics",
                 "date_received": datetime(2026, 11, 20)})
    database[queries.COMPLAINTS].insert_many(docs)
    yield database
    client.drop_database(TEST_DB)
    client.close()


def test_analysis_window_follows_r2_r3(db):
    # Newest complaint 20 Nov 2026 -> month M-2 = September -> end (exclusive) 1 Oct 2026.
    assert queries.analysis_window(db) == (datetime(2017, 5, 1), datetime(2026, 10, 1))


def test_population_reference_is_50_states_plus_dc():
    population = queries.state_population()
    assert len(population) == 51 and "DC" in population and "PR" not in population
    assert sum(population.values()) == 331_449_281  # official 2020 resident population


def test_complaints_by_state_counts_and_per_capita(db):
    rows = {r["state"]: r for r in queries.complaints_by_state(db)}
    # Only complaints inside the window are counted (the 8 outside ones are not).
    assert {s: r["complaints"] for s, r in rows.items()} == {
        "TX": 150, "CA": 100, "WY": 10, None: 5, "PR": 3}
    tx_pop = queries.state_population()["TX"]
    assert rows["TX"]["per_100k"] == round(150 / tx_pop * 100_000, 2)
    assert rows["PR"]["per_100k"] is None and rows[None]["per_100k"] is None


def test_issue_mix_vs_national(db):
    rows = queries.issue_mix_vs_national(db)
    tx = {r["issue"]: r for r in rows if r["state"] == "TX"}
    # National (states known): debt not owed 180 of 263, communication 83 of 263.
    not_owed = tx["Attempts to collect debt not owed"]
    assert not_owed["state_share_pct"] == 80.0
    assert not_owed["national_share_pct"] == round(100 * 180 / 263, 2)
    assert not_owed["diff_pp"] == round(80 - 100 * 180 / 263, 2)
    # Shares inside one state add up to 100.
    assert sum(r["state_share_pct"] for r in tx.values()) == pytest.approx(100)
    # Complaints without a state are not in Q5; small states are flagged, not hidden.
    assert None not in {r["state"] for r in rows}
    wy = [r for r in rows if r["state"] == "WY"]
    assert wy and all(r["too_few"] and r["diff_pp"] is None for r in wy)


def test_issue_mix_top_n(db):
    rows = queries.issue_mix_vs_national(db, top_n=1)
    assert len([r for r in rows if r["state"] == "TX"]) == 1


def test_build_aggregates_writes_state_collections(db):
    result = build_aggregates(db)
    assert result["built"] == {"agg_state": 5, "agg_state_issue_mix": 6}
    assert set(result["skipped"]) == {"sub_issue", "response"}  # not written yet
    doc = db["agg_state"].find_one({"state": "TX"})
    assert doc["complaints"] == 150 and doc["window_end"] == datetime(2026, 10, 1)
    # Rebuilding replaces the collection instead of adding duplicates.
    build_aggregates(db)
    assert db["agg_state"].count_documents({}) == 5
    assert "agg_state__tmp" not in db.list_collection_names()

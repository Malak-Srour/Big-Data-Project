"""Tests for section C (Q6-Q8, owner Malak): database/queries.py + database/aggregates.py.

They use a separate database `cfpb_test_responses` (dropped at the end) filled with
a small hand-made data set, so every expected number can be checked on paper.
Run:  docker compose exec -T pipeline pytest -v tests/test_database_responses.py
"""

from datetime import datetime

import pytest

from database import mongo_client, queries
from database.aggregates import build_aggregates

TEST_DB = "cfpb_test_responses"
MARCH, APRIL = datetime(2024, 3, 15), datetime(2024, 4, 10)
NOT_OWED, TACTICS = "Attempts to collect debt not owed", "Communication tactics"
EXPLANATION, MONETARY = "Closed with explanation", "Closed with monetary relief"
NON_MONETARY, UNTIMELY = "Closed with non-monetary relief", "Untimely response"

# (state, issue, company_response, timely, date_received, how many) - inside the window
ROWS = [
    ("TX", NOT_OWED, EXPLANATION, True, MARCH, 80),
    ("TX", NOT_OWED, MONETARY, True, MARCH, 10),
    ("TX", TACTICS, NON_MONETARY, True, APRIL, 40),
    ("TX", TACTICS, UNTIMELY, False, APRIL, 20),
    ("TX", TACTICS, "In progress", None, APRIL, 5),   # outcome unknown: not in shares
    ("WY", NOT_OWED, EXPLANATION, False, MARCH, 10),  # < 100: too few (R5)
    (None, NOT_OWED, None, True, MARCH, 2),           # no state, no response
]
# Totals by hand - final responses: 80 + 10 + 40 + 20 + 10 = 160
#   explanation 90, non-monetary 40, untimely 20, monetary 10 -> relief 50 / 160


@pytest.fixture(scope="module")
def db():
    client = mongo_client.get_client()
    client.drop_database(TEST_DB)
    database = client[TEST_DB]
    docs = []
    for state, issue, response, timely, received, n in ROWS:
        docs += [{"state": state, "issue": issue, "company_response": response,
                  "timely": timely, "date_received": received} for _ in range(n)]
    # Outside the window: before R2 start, and the newest complaint (month M).
    docs += [{"state": "TX", "issue": NOT_OWED, "company_response": MONETARY, "timely": True,
              "date_received": datetime(2017, 4, 30)} for _ in range(3)]
    docs.append({"state": "TX", "issue": NOT_OWED, "company_response": EXPLANATION,
                 "timely": True, "date_received": datetime(2026, 11, 20)})
    for i, doc in enumerate(docs, start=1):
        doc["_id"] = i
    database[queries.COMPLAINTS].insert_many(docs)
    yield database
    client.drop_database(TEST_DB)
    client.close()


def test_response_categories_national(db):
    q6 = queries.response_categories(db)
    assert q6["final_responses"] == 160
    assert q6["in_progress"] == 5 and q6["no_response"] == 2
    assert q6["in_progress_pct"] == round(100 * 5 / 165, 2)
    assert q6["shares_pct"] == {EXPLANATION: 56.25, NON_MONETARY: 25.0,
                                UNTIMELY: 12.5, MONETARY: 6.25}
    assert q6["relief_pct"] == 31.25
    assert q6["monetary_relief_pct"] == 6.25 and q6["non_monetary_relief_pct"] == 25.0
    assert sum(q6["shares_pct"].values()) == pytest.approx(100)


def test_response_categories_for_one_state(db):
    tx = queries.response_categories(db, state="TX")
    assert tx["final_responses"] == 150 and tx["relief_pct"] == round(100 * 50 / 150, 2)
    wy = queries.response_categories(db, state="WY")
    assert wy["too_few"] and wy["relief_pct"] is None and wy["final_responses"] == 10


def test_timely_rate_overall_state_month(db):
    [overall] = queries.timely_rate(db)
    # timely not null: 150 (TX) + 10 (WY) + 2 (no state) = 162, of which 132 timely.
    assert (overall["timely"], overall["with_value"]) == (132, 162)
    assert overall["rate_pct"] == round(100 * 132 / 162, 2)

    by_state = {r["group"]: r for r in queries.timely_rate(db, by="state")}
    assert by_state["TX"]["rate_pct"] == round(100 * 130 / 150, 2)
    assert by_state["WY"]["too_few"] and by_state["WY"]["rate_pct"] is None

    by_month = {r["group"]: r for r in queries.timely_rate(db, by="month")}
    assert set(by_month) == {"2024-03", "2024-04"}
    assert by_month["2024-04"]["rate_pct"] == round(100 * 40 / 60, 2)

    with pytest.raises(ValueError):
        queries.timely_rate(db, by="company")


def test_response_by_issue(db):
    rows = queries.response_by_issue(db)
    assert [r["issue"] for r in rows] == [NOT_OWED, TACTICS]  # highest relief first
    not_owed, tactics = rows
    assert not_owed["final_responses"] == 100 and not_owed["relief_pct"] == 10.0
    assert tactics["too_few"] and tactics["relief_pct"] is None  # only 60 final


def test_build_aggregates_writes_response_collections(db):
    result = build_aggregates(db)
    assert "response" not in result["skipped"]
    built = result["built"]
    assert built["agg_response"] == 3  # national + TX + WY
    assert built["agg_timely"] == 6  # overall + 3 states (incl. none) + 2 months
    assert built["agg_response_by_issue"] == 2
    national = db["agg_response"].find_one({"scope": "national"})
    assert national["relief_pct"] == 31.25
    assert db["agg_timely"].count_documents({"by": "month"}) == 2

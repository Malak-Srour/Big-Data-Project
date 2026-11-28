"""Unit tests for ingestion/api_collector.py with a fake HTTP session (no network, no Docker)."""

from __future__ import annotations

import json
from datetime import date

import pytest
import requests

from ingestion import api_collector
from ingestion.common import minio_client, state
from tests.fakes import FakeMinio


class FakeResponse:
    def __init__(self, status: int, payload: dict | None = None, headers: dict | None = None):
        self.status_code = status
        self._payload = payload or {}
        self.content = json.dumps(self._payload).encode()
        self.headers = headers or {}

    def json(self):
        return self._payload


class FakeSession:
    """Serves a scripted list of responses per day; records every request."""

    def __init__(self, per_day: dict[str, list], errors: list | None = None):
        self.per_day = {d: list(r) for d, r in per_day.items()}
        self.errors = list(errors or [])
        self.calls: list[dict] = []

    def get(self, url, params, timeout, headers):
        self.calls.append(dict(params))
        if self.errors:
            err = self.errors.pop(0)
            if isinstance(err, Exception):
                raise err
            return err
        queue = self.per_day.get(params["date_received_min"], [])
        return queue.pop(0) if queue else FakeResponse(200, page([], 0))


def page(ids: list[int], total: int, day: str = "2025-03-01") -> dict:
    hits = [{"_source": {"complaint_id": i, "date_received": f"{day}T12:00:00-05:00",
                         "product": "Debt collection"}} for i in ids]
    return {"hits": {"hits": hits, "total": {"value": total, "relation": "eq"}}}


@pytest.fixture()
def client(monkeypatch):
    monkeypatch.setenv("MINIO_BUCKET", "cfpb")
    fake = FakeMinio()
    fake.make_bucket("cfpb")
    return fake


def no_sleep(_):
    pass


def test_paginates_and_stores_pages_unchanged(client):
    first, second = list(range(100)), list(range(100, 150))
    session = FakeSession({"2025-03-01": [FakeResponse(200, page(first, 150)), FakeResponse(200, page(second, 150))]})
    details = api_collector.run(since=date(2025, 3, 1), until=date(2025, 3, 2), client=client,
                                session=session, sleep=no_sleep)

    assert [c["frm"] for c in session.calls] == [0, 100]
    assert session.calls[0]["size"] == 100
    assert session.calls[0]["date_received_max"] == "2025-03-02"  # exclusive upper bound
    assert details["records"] == 150 and details["pages"] == 2
    pages = minio_client.list_objects(client, prefix="raw/api/")
    assert len(pages) == 2 and pages[0].endswith("page_00001.json")
    stored = json.loads(client.get_object("cfpb", pages[1]).read())
    assert stored == page(second, 150)


def test_advances_high_water_mark_on_success(client):
    session = FakeSession({"2025-03-02": [FakeResponse(200, page([1, 2], 2, day="2025-03-02"))]})
    api_collector.run(since=date(2025, 3, 1), until=date(2025, 3, 3), client=client, session=session, sleep=no_sleep)
    assert state.read_high_water_mark(client) == date(2025, 3, 2)


def test_uses_high_water_mark_minus_overlap(client):
    state.advance_high_water_mark(client, date(2025, 3, 10), "historical", "h1")
    start, end = api_collector.resolve_window(client, None, date(2025, 3, 12))
    assert start == date(2025, 3, 10 - api_collector.OVERLAP_DAYS) and end == date(2025, 3, 12)


def test_no_mark_and_no_since_is_an_error(client):
    with pytest.raises(api_collector.CollectorError):
        api_collector.resolve_window(client, None, None)


def test_retries_then_succeeds(client):
    waits = []
    session = FakeSession(
        {"2025-03-01": [FakeResponse(200, page([1], 1))]},
        errors=[FakeResponse(503), requests.ConnectionError("boom"), FakeResponse(429, headers={"Retry-After": "7"})],
    )
    details = api_collector.run(since=date(2025, 3, 1), until=date(2025, 3, 2), client=client,
                                session=session, sleep=waits.append)
    assert details["records"] == 1
    assert waits[:3] == [2.0, 4.0, 7.0]  # exponential backoff, then Retry-After


def test_forbidden_fails_fast_and_keeps_mark(client):
    state.advance_high_water_mark(client, date(2025, 3, 1), "historical", "h1")
    session = FakeSession({}, errors=[FakeResponse(403)])
    with pytest.raises(api_collector.CollectorError, match="403"):
        api_collector.run(since=date(2025, 3, 1), until=date(2025, 3, 5), client=client,
                          session=session, sleep=no_sleep)
    assert len(session.calls) == 1                      # not retried
    assert state.read_high_water_mark(client) == date(2025, 3, 1)  # unchanged
    log_name = minio_client.list_objects(client, prefix="state/run_logs/api_collector/")[0]
    assert json.loads(client.get_object("cfpb", log_name).read())["status"] == "failed"


def test_main_exit_code_3_when_blocked(client, monkeypatch, capsys):
    session = FakeSession({}, errors=[FakeResponse(403)])
    monkeypatch.setattr(minio_client, "get_client", lambda: client)
    monkeypatch.setattr(api_collector.requests, "Session", lambda: session)
    assert api_collector.main(["--since", "2025-03-01", "--until", "2025-03-02"]) == api_collector.EXIT_BLOCKED == 3
    assert "BLOCKED" in capsys.readouterr().err
    log_name = minio_client.list_objects(client, prefix="state/run_logs/api_collector/")[0]
    log = json.loads(client.get_object("cfpb", log_name).read())
    assert log["status"] == "failed" and "AccessBlocked" in log["error"]


def test_main_prints_unchanged_when_no_pages(client, monkeypatch, capsys):
    monkeypatch.setattr(minio_client, "get_client", lambda: client)
    monkeypatch.setattr(api_collector.requests, "Session", lambda: FakeSession({}))
    assert api_collector.main(["--since", "2025-03-01", "--until", "2025-03-02"]) == 0
    assert "result=unchanged" in capsys.readouterr().out

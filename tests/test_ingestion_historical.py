"""Unit tests for ingestion/historical_load.py and ingestion/common/state.py (no Docker needed)."""

from __future__ import annotations

import csv
import json
import zipfile
from datetime import date
from pathlib import Path

import pytest
import requests

from ingestion import historical_load
from ingestion.common import minio_client, state
from tests.fakes import FakeMinio

SAMPLE_CSV = Path(__file__).parent / "sample" / "sample.csv"


@pytest.fixture()
def client(monkeypatch):
    monkeypatch.setenv("MINIO_BUCKET", "cfpb")
    fake = FakeMinio()
    fake.make_bucket("cfpb")
    return fake


@pytest.fixture()
def sample_zip(tmp_path) -> Path:
    """A tiny complaints.csv.zip built from the dev sample (+ one non-debt row)."""
    with open(SAMPLE_CSV, encoding="utf-8", newline="") as fh:
        rows = list(csv.reader(fh))
    header, body = rows[0], rows[1:201]
    other = list(body[0])
    other[header.index("Product")] = "Mortgage"
    other[header.index("Date received")] = "2099-01-01"  # must NOT become the high-water mark
    csv_path = tmp_path / "complaints.csv"
    with open(csv_path, "w", encoding="utf-8", newline="") as fh:
        csv.writer(fh, lineterminator="\n").writerows([header, *body, other])
    zip_path = tmp_path / "complaints.csv.zip"
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.write(csv_path, "complaints.csv")
    return zip_path


def test_scan_zip_counts_and_high_water_mark(sample_zip):
    scan = historical_load.scan_zip(sample_zip)
    assert scan["rows_total"] == 201
    assert scan["rows_product"] == 200
    assert scan["rows_malformed"] == 0
    with open(SAMPLE_CSV, encoding="utf-8", newline="") as fh:
        expected = max(r["Date received"] for _, r in zip(range(200), csv.DictReader(fh)))
    assert scan["max_date_received"] == expected


def test_run_uploads_unchanged_and_writes_state(client, sample_zip):
    details = historical_load.run(str(sample_zip), client=client)

    assert details["uploaded"] is True
    stored = client.get_object("cfpb", details["object"]).read()
    assert stored == sample_zip.read_bytes()  # raw layer = byte-for-byte copy
    assert minio_client.object_metadata(client, details["object"])["sha256"] == details["sha256"]

    mark = state.read_high_water_mark(client)
    assert mark == date.fromisoformat(details["scan"]["max_date_received"])

    logs = minio_client.list_objects(client, prefix="state/run_logs/historical_load/")
    assert len(logs) == 1
    log = json.loads(client.get_object("cfpb", logs[0]).read())
    assert log["status"] == "succeeded"


def test_run_is_idempotent(client, sample_zip):
    first = historical_load.run(str(sample_zip), client=client)
    second = historical_load.run(str(sample_zip), client=client)
    assert second["uploaded"] is False
    assert second["object"] == first["object"]
    zips = [n for n in minio_client.list_objects(client, prefix="raw/historical/") if n.endswith(".zip")]
    assert len(zips) == 1


def test_failed_run_is_logged(client, tmp_path):
    with pytest.raises(FileNotFoundError):
        historical_load.run(str(tmp_path / "missing.zip"), client=client)
    logs = minio_client.list_objects(client, prefix="state/run_logs/historical_load/")
    log = json.loads(client.get_object("cfpb", logs[0]).read())
    assert log["status"] == "failed" and "FileNotFoundError" in log["error"]


def test_high_water_mark_never_moves_backwards(client):
    assert state.advance_high_water_mark(client, date(2025, 5, 1), "test", "r1") is True
    assert state.advance_high_water_mark(client, date(2025, 4, 1), "test", "r2") is False
    assert state.read_high_water_mark(client) == date(2025, 5, 1)


# --------------------------------------------------------------------------- download, HEAD check, retention
URL = "https://example.test/complaints.csv.zip"


class FakeHttpResponse:
    """Minimal stand-in for a streamed requests.Response."""

    def __init__(self, status: int, body: bytes = b"", headers: dict | None = None, fail_after: int | None = None):
        self.status_code = status
        self.body = body
        self.headers = requests.structures.CaseInsensitiveDict(headers or {})  # like requests
        self.fail_after = fail_after  # simulate a dropped connection after N bytes

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def iter_content(self, chunk_size):
        if self.fail_after is None:
            yield self.body
            return
        yield self.body[: self.fail_after]
        raise requests.ConnectionError("connection reset")


class FakeHttpSession:
    """Scripted HEAD / GET answers; records every request."""

    def __init__(self, head=None, gets=()):
        self.head_response = head or FakeHttpResponse(405)
        self.gets = list(gets)
        self.head_calls, self.get_calls = 0, []

    def head(self, url, headers, timeout, allow_redirects):
        self.head_calls += 1
        return self.head_response

    def get(self, url, headers, stream, timeout):
        self.get_calls.append(dict(headers))
        return self.gets.pop(0)


def full(body: bytes, etag: str = '"v1"') -> FakeHttpResponse:
    return FakeHttpResponse(200, body, {"ETag": etag, "Last-Modified": "Sat, 28 Nov 2026 05:00:00 GMT",
                                        "Content-Length": str(len(body))})


def no_sleep(_):
    pass


def test_download_stores_validators_and_head_unchanged_skips_download(client, sample_zip):
    body = sample_zip.read_bytes()
    first = historical_load.run(URL, client=client, session=FakeHttpSession(gets=[full(body)]), sleep=no_sleep)
    assert first["result"] == "uploaded"
    meta = minio_client.object_metadata(client, first["object"])
    assert meta["source-etag"] == '"v1"' and meta["source-content-length"] == str(len(body))

    # Next day: HEAD answers the same validators -> no GET at all.
    session = FakeHttpSession(head=FakeHttpResponse(200, headers=full(body).headers))
    second = historical_load.run(URL, client=client, session=session, sleep=no_sleep)
    assert session.head_calls == 1 and session.get_calls == []
    assert second["result"] == "unchanged" and second["unchanged_by"] == "http-validators"
    assert last_log(client)["details"]["result"] == "unchanged"


def test_head_with_new_etag_downloads_again(client, sample_zip):
    body = sample_zip.read_bytes()
    historical_load.run(URL, client=client, session=FakeHttpSession(gets=[full(body)]), sleep=no_sleep)
    session = FakeHttpSession(head=FakeHttpResponse(200, headers=full(body, '"v2"').headers),
                              gets=[full(body, '"v2"')])
    details = historical_load.run(URL, client=client, session=session, sleep=no_sleep)
    assert len(session.get_calls) == 1
    assert details["result"] == "unchanged" and details["unchanged_by"] == "sha256"  # same bytes


class BodyMustNotBeRead(FakeHttpResponse):
    def iter_content(self, chunk_size):
        raise AssertionError("the body was downloaded although the file is unchanged")


def test_head_refused_but_get_headers_unchanged_skips_body(client, sample_zip):
    """The real CFPB host: HEAD -> 403, GET -> 200 with ETag / Last-Modified."""
    body = sample_zip.read_bytes()
    historical_load.run(URL, client=client, session=FakeHttpSession(gets=[full(body)]), sleep=no_sleep)
    session = FakeHttpSession(head=FakeHttpResponse(403), gets=[BodyMustNotBeRead(200, b"", full(body).headers)])
    details = historical_load.run(URL, client=client, session=session, sleep=no_sleep)
    assert details["result"] == "unchanged" and details["source_used"] == "url"
    assert session.get_calls[0]["If-None-Match"] == '"v1"'  # conditional GET
    assert session.get_calls[0]["If-Modified-Since"] == "Sat, 28 Nov 2026 05:00:00 GMT"


def test_get_304_not_modified_is_unchanged(client, sample_zip):
    body = sample_zip.read_bytes()
    historical_load.run(URL, client=client, session=FakeHttpSession(gets=[full(body)]), sleep=no_sleep)
    session = FakeHttpSession(head=FakeHttpResponse(403), gets=[FakeHttpResponse(304)])
    assert historical_load.run(URL, client=client, session=session, sleep=no_sleep)["result"] == "unchanged"


def test_is_unchanged_needs_a_version_marker():
    assert historical_load.is_unchanged({"content-length": "5"}, {"content-length": "5"}) is False
    assert historical_load.is_unchanged({"etag": "a", "content-length": "5"}, {"etag": "a", "content-length": "6"}) is False
    assert historical_load.is_unchanged({"last-modified": "x"}, {"last-modified": "x"}) is True


def test_download_resumes_after_dropped_connection(tmp_path):
    body = bytes(range(256)) * 40
    cut = 1000
    session = FakeHttpSession(gets=[
        FakeHttpResponse(200, body, full(body).headers, fail_after=cut),
        FakeHttpResponse(206, body[cut:], {"ETag": '"v1"', "Content-Range": f"bytes {cut}-{len(body) - 1}/{len(body)}"}),
    ])
    waits = []
    dest = tmp_path / "out.zip"
    validators = historical_load.download_zip(URL, dest, session=session, sleep=waits.append)
    assert dest.read_bytes() == body
    assert session.get_calls[1]["Range"] == f"bytes={cut}-" and session.get_calls[1]["If-Range"] == '"v1"'
    assert validators["content-length"] == str(len(body)) and waits == [5.0]


def test_download_retries_on_incomplete_file_and_gives_up(tmp_path):
    short = FakeHttpResponse(200, b"abc", {"Content-Length": "10"})  # server announced 10 bytes
    session = FakeHttpSession(gets=[short, short, short])
    with pytest.raises(historical_load.DownloadError, match="incomplete download"):
        historical_load.download_zip(URL, tmp_path / "out.zip", session=session, attempts=3, sleep=no_sleep)
    assert len(session.get_calls) == 3


def blocked_session() -> FakeHttpSession:
    """The real situation on our network: HEAD and GET both answer 403."""
    return FakeHttpSession(head=FakeHttpResponse(403), gets=[FakeHttpResponse(403)])


def last_log(client) -> dict:
    """Most recent historical_load run log (run ids of the same second sort randomly)."""
    names = minio_client.list_objects(client, prefix="state/run_logs/historical_load/")
    logs = [json.loads(client.get_object("cfpb", n).read()) for n in names]
    return max(logs, key=lambda log: log["finished_at"])


def test_blocked_url_and_no_inbox_file_exits_3(client, monkeypatch, tmp_path, capsys):
    session = blocked_session()
    monkeypatch.setattr(minio_client, "get_client", lambda: client)
    monkeypatch.setattr(historical_load.requests, "Session", lambda: session)
    monkeypatch.setattr(historical_load, "LOCAL_ZIP", str(tmp_path / "missing.zip"))
    assert historical_load.main([URL]) == 3
    assert len(session.get_calls) == 1  # not retried
    assert "Download complaints.csv.zip in a browser" in capsys.readouterr().err
    log = last_log(client)
    assert log["status"] == "failed" and log["details"]["url_blocked"] is True


def test_blocked_url_uses_new_inbox_file(client, sample_zip):
    details = historical_load.run(URL, client=client, session=blocked_session(), sleep=no_sleep, inbox=sample_zip)
    assert details["result"] == "uploaded" and details["source_used"] == "local_inbox"
    assert details["url_blocked"] is True and details["inbox_modified_at"]
    assert client.get_object("cfpb", details["object"]).read() == sample_zip.read_bytes()
    assert state.read_high_water_mark(client) is not None  # scanned like `make ingest ZIP=...`
    assert last_log(client)["details"]["source_used"] == "local_inbox"


def test_blocked_url_and_identical_inbox_file_is_unchanged(client, sample_zip, monkeypatch, capsys):
    historical_load.run(str(sample_zip), client=client)  # the snapshot already in the raw layer
    monkeypatch.setattr(minio_client, "get_client", lambda: client)
    monkeypatch.setattr(historical_load.requests, "Session", blocked_session)
    monkeypatch.setattr(historical_load, "LOCAL_ZIP", str(sample_zip))
    assert historical_load.main([URL]) == 0  # not an error
    assert "result=unchanged" in capsys.readouterr().out
    log = last_log(client)
    assert log["details"]["source_used"] == "local_inbox" and log["details"]["unchanged_by"] == "sha256"
    zips = [n for n in minio_client.list_objects(client, prefix="raw/historical/") if n.endswith(".zip")]
    assert len(zips) == 1


def variant(zip_path: Path, tag: str) -> Path:
    """Copy of the sample ZIP with different bytes (a ZIP comment), same CSV."""
    out = zip_path.with_name(f"complaints_{tag}.zip")
    out.write_bytes(zip_path.read_bytes())
    with zipfile.ZipFile(out, "a") as zf:
        zf.comment = tag.encode()
    return out


def test_retention_keeps_newest_snapshots(client, sample_zip, monkeypatch):
    from datetime import datetime, timezone

    monkeypatch.setattr(historical_load, "KEEP_SNAPSHOTS", 2)
    for day in (1, 2, 3):
        monkeypatch.setattr(historical_load, "utc_now", lambda d=day: datetime(2026, 11, d, tzinfo=timezone.utc))
        details = historical_load.run(str(variant(sample_zip, f"v{day}")), client=client, skip_scan=True)
    zips = [n for n in minio_client.list_objects(client, prefix="raw/historical/") if n.endswith(".zip")]
    assert zips == ["raw/historical/ingest_date=2026-11-02/complaints.csv.zip",
                    "raw/historical/ingest_date=2026-11-03/complaints.csv.zip"]
    old = "raw/historical/ingest_date=2026-11-01/"
    assert details["retention_removed"] == [old + "complaints.csv.zip", old + "complaints.csv.gz",
                                            old + "manifest.json"]       # the whole old snapshot
    assert not minio_client.list_objects(client, prefix=old)


def test_retention_never_deletes_the_newest(client, sample_zip, monkeypatch):
    from datetime import datetime, timezone

    for day in (1, 2):
        monkeypatch.setattr(historical_load, "utc_now", lambda d=day: datetime(2026, 11, d, tzinfo=timezone.utc))
        historical_load.run(str(variant(sample_zip, f"v{day}")), client=client, skip_scan=True)
    historical_load.apply_retention(client, keep=0)  # nonsense value -> still keeps one
    zips = [n for n in minio_client.list_objects(client, prefix="raw/historical/") if n.endswith(".zip")]
    assert zips == ["raw/historical/ingest_date=2026-11-02/complaints.csv.zip"]


def test_second_file_on_the_same_day_gets_its_own_name(client, sample_zip, monkeypatch):
    from datetime import datetime, timedelta, timezone

    monkeypatch.setattr(historical_load, "KEEP_SNAPSHOTS", 5)
    monkeypatch.setattr(historical_load, "utc_now", lambda: datetime(2026, 11, 5, tzinfo=timezone.utc))
    first = historical_load.run(str(variant(sample_zip, "morning")), client=client, skip_scan=True)
    second = historical_load.run(str(variant(sample_zip, "evening")), client=client, skip_scan=True)
    assert first["object"] == "raw/historical/ingest_date=2026-11-05/complaints.csv.zip"
    assert second["object"] == ("raw/historical/ingest_date=2026-11-05/"
                                 f"complaints-{second['sha256'][:8]}.csv.zip")
    assert minio_client.object_metadata(client, first["object"])["sha256"] == first["sha256"]  # not overwritten
    # the newest upload wins, whatever its name (it sorts before complaints.csv.zip by name)
    client.buckets["cfpb"][first["object"]].last_modified -= timedelta(minutes=5)
    assert historical_load.newest_snapshot(client) == second["object"]
    # retention keeps the newest one, not the one with the "biggest" name
    folder = "raw/historical/ingest_date=2026-11-05/"
    assert historical_load.apply_retention(client, keep=1) == [
        first["object"], folder + "complaints.csv.gz", folder + "manifest.json"]
    assert historical_load.newest_snapshot(client) == second["object"]
    tag = second["sha256"][:8]   # the second file's companions carry its own name tag and stay
    assert sorted(minio_client.list_objects(client, prefix=folder)) == [
        f"{folder}complaints-{tag}.csv.gz", f"{folder}complaints-{tag}.csv.zip", f"{folder}manifest-{tag}.json"]


# --------------------------------------------------------------------------- extracted copy + manifest
def zip_csv_bytes(zip_path: Path) -> bytes:
    with zipfile.ZipFile(zip_path) as zf:
        return zf.read("complaints.csv")


def test_new_snapshot_gets_extracted_copy_and_manifest(client, sample_zip):
    import gzip
    import hashlib

    details = historical_load.run(str(sample_zip), client=client)
    folder = details["object"].rsplit("/", 1)[0] + "/"
    assert details["csv_gz_object"] == folder + "complaints.csv.gz"
    assert details["manifest_object"] == folder + "manifest.json"

    csv_bytes = zip_csv_bytes(sample_zip)
    extracted = gzip.decompress(client.get_object("cfpb", details["csv_gz_object"]).read())
    assert extracted == csv_bytes                                 # gunzip = the extracted file
    sha = hashlib.sha256(csv_bytes).hexdigest()
    assert minio_client.object_metadata(client, details["csv_gz_object"])["csv-sha256"] == sha

    manifest = json.loads(client.get_object("cfpb", details["manifest_object"]).read())
    run_log = last_log(client)
    assert manifest["snapshot"] == details["object"] and manifest["run_id"] == run_log["run_id"]
    assert manifest["zip"] == {"size_bytes": sample_zip.stat().st_size, "sha256": details["sha256"]}
    assert manifest["csv"]["sha256"] == sha and manifest["csv"]["size_bytes"] == len(csv_bytes)
    assert (manifest["rows_total"], manifest["rows_product"], manifest["rows_malformed"]) == (201, 200, 0)
    assert manifest["max_date_received"] == details["scan"]["max_date_received"]
    assert manifest["source_used"] == "local_path" and manifest["source_url"] is None
    assert manifest["created_by"] == "historical_load" and manifest["downloaded_at"]

    # companions are never taken for snapshots
    assert historical_load.snapshots_newest_first(client) == [details["object"]]
    assert historical_load.find_existing_by_hash(client, details["sha256"]) == details["object"]

    log = run_log["details"]
    assert log["result"] == "uploaded" and log["records"] == 201
    assert log["high_water_mark_for_next_run"] == details["scan"]["max_date_received"]
    assert log["csv_sha256"] == sha and log["request"]["requested_window"].startswith("full file")


def test_manifest_of_a_url_download_has_validators_and_http_stats(client, sample_zip):
    body = sample_zip.read_bytes()
    details = historical_load.run(URL, client=client, session=FakeHttpSession(gets=[full(body)]), sleep=no_sleep)
    manifest = json.loads(client.get_object("cfpb", details["manifest_object"]).read())
    assert manifest["source_url"] == URL and manifest["source_used"] == "url"
    assert manifest["http_validators"]["etag"] == '"v1"'
    http = last_log(client)["details"]["http"]
    assert http["head_status"] == 405 and http["get_statuses"] == [200]
    assert (http["attempts"], http["retries"]) == (1, 0)


def test_skip_scan_still_stores_the_extracted_copy(client, sample_zip):
    details = historical_load.run(str(sample_zip), client=client, skip_scan=True)
    manifest = json.loads(client.get_object("cfpb", details["manifest_object"]).read())
    assert manifest["rows_total"] is None and manifest["csv"]["sha256"]
    assert minio_client.object_exists(client, details["csv_gz_object"])
    assert state.read_high_water_mark(client) is None             # no scan -> no mark


def test_companion_names():
    folder = "raw/historical/ingest_date=2026-11-05"
    assert historical_load.companion_names(f"{folder}/complaints.csv.zip") == {
        "csv_gz": f"{folder}/complaints.csv.gz", "manifest": f"{folder}/manifest.json"}
    assert historical_load.companion_names(f"{folder}/complaints-1a2b3c4d.csv.zip") == {
        "csv_gz": f"{folder}/complaints-1a2b3c4d.csv.gz", "manifest": f"{folder}/manifest-1a2b3c4d.json"}


def put_old_snapshot(client, sample_zip, sha256: str | None = None) -> str:
    """A snapshot as stored before the extracted copy existed: only the ZIP."""
    import hashlib
    import io

    name = "raw/historical/ingest_date=2026-11-28/complaints.csv.zip"
    data = sample_zip.read_bytes()
    client.put_object("cfpb", name, io.BytesIO(data), len(data), metadata={
        "sha256": sha256 or hashlib.sha256(data).hexdigest(), "source": URL, "run_id": "old-run",
        "source-etag": '"v0"'})
    return name


def test_backfill_manifest_creates_both_objects_once(client, sample_zip, tmp_path, monkeypatch):
    import tempfile

    (tmp_path / "tmp").mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path / "tmp"))
    name = put_old_snapshot(client, sample_zip)
    details = historical_load.backfill_manifest(client)
    assert details["result"] == "created"
    names = historical_load.companion_names(name)
    manifest = json.loads(client.get_object("cfpb", names["manifest"]).read())
    assert manifest["created_by"] == "backfill-manifest" and manifest["run_id"] == "old-run"
    assert manifest["source_url"] == URL and manifest["http_validators"] == {"etag": '"v0"'}
    assert manifest["rows_product"] == 200 and manifest["backfill_run_id"] == last_log(client)["run_id"]
    assert minio_client.object_exists(client, names["csv_gz"])
    assert list((tmp_path / "tmp").iterdir()) == []               # temp files cleaned up

    assert historical_load.backfill_manifest(client)["result"] == "already_present"  # idempotent
    assert historical_load.snapshots_newest_first(client) == [name]


def test_backfill_refuses_a_zip_that_does_not_match_its_sha256(client, sample_zip):
    put_old_snapshot(client, sample_zip, sha256="0" * 64)
    with pytest.raises(RuntimeError, match="differs from the stored"):
        historical_load.backfill_manifest(client)
    assert last_log(client)["status"] == "failed"
    assert not minio_client.list_objects(client, prefix="raw/historical/ingest_date=2026-11-28/manifest")


def test_backfill_command_line(client, sample_zip, monkeypatch, capsys):
    monkeypatch.setattr(minio_client, "get_client", lambda: client)
    assert historical_load.main(["--backfill-manifest"]) == 0
    assert "backfill-manifest result=no_snapshot" in capsys.readouterr().out
    put_old_snapshot(client, sample_zip)
    assert historical_load.main(["--backfill-manifest"]) == 0
    assert "backfill-manifest result=created" in capsys.readouterr().out


def test_blocked_run_log_has_status_outcome_and_mark(client, monkeypatch, tmp_path):
    state.advance_high_water_mark(client, date(2026, 11, 20), "historical", "h1")
    monkeypatch.setattr(minio_client, "get_client", lambda: client)
    monkeypatch.setattr(historical_load.requests, "Session", blocked_session)
    monkeypatch.setattr(historical_load, "LOCAL_ZIP", str(tmp_path / "missing.zip"))
    assert historical_load.main([URL]) == 3
    details = last_log(client)["details"]
    assert details["result"] == "blocked"
    assert details["http"]["head_status"] == 403 and details["http"]["get_statuses"] == [403]
    assert details["high_water_mark_for_next_run"] == "2026-11-20"
    assert details["source"] == URL and details["request"]["user_agent"] == historical_load.USER_AGENT


def test_download_stats_count_retries_and_resumes(tmp_path):
    body = bytes(range(256)) * 40
    cut = 1000
    session = FakeHttpSession(gets=[
        FakeHttpResponse(200, body, full(body).headers, fail_after=cut),
        FakeHttpResponse(206, body[cut:], {"ETag": '"v1"', "Content-Range": f"bytes {cut}-{len(body) - 1}/{len(body)}"}),
    ])
    http: dict = {}
    historical_load.download_zip(URL, tmp_path / "out.zip", session=session, sleep=no_sleep, http=http)
    assert http["get_statuses"] == [200, "ConnectionError", 206] and http["get_status"] == 206
    assert (http["attempts"], http["retries"], http["resumed_from_bytes"]) == (2, 1, [cut])


def test_raw_manifest_rows_show_one_snapshot_with_its_manifest(client, sample_zip, monkeypatch):
    """database.aggregates.raw_manifest_rows (the dashboard's raw-file list) on a real load.

    Needs no MongoDB: only the rows are built here; the MongoDB swap is tested in
    tests/test_database_sub_issues.py.
    """
    import io

    from database import aggregates

    monkeypatch.setattr(historical_load, "KEEP_SNAPSHOTS", 5)
    details = historical_load.run(str(sample_zip), client=client)
    old = "raw/historical/ingest_date=2026-01-01/complaints.csv.zip"   # stored before manifests existed
    client.put_object("cfpb", old, io.BytesIO(b"zip"), 3, metadata={"sha256": "a" * 64})
    rows = {r["object"]: r for r in aggregates.raw_manifest_rows(client)}

    snapshot = rows[details["object"]]
    assert snapshot["kind"] == "historical"
    assert (snapshot["rows_total"], snapshot["rows_product"], snapshot["rows_malformed"]) == (201, 200, 0)
    assert snapshot["csv_sha256"] == details["csv_sha256"] and snapshot["source_used"] == "local_path"
    assert snapshot["manifest_object"] == details["manifest_object"]
    assert rows[details["csv_gz_object"]]["kind"] == "historical_extracted"
    assert rows[details["manifest_object"]]["kind"] == "historical_manifest"
    assert rows[details["csv_gz_object"]]["snapshot"] == details["object"]
    snapshots = sorted(r["object"] for r in rows.values() if r["kind"] == "historical")
    assert snapshots == sorted([old, details["object"]])                   # companions are not snapshots
    assert "rows_total" not in rows[old]                                   # no manifest: plain row

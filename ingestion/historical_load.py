"""Load the full CFPB complaints file (daily bulk snapshot) into the raw layer.

Used twice:
  * once at the start, to land the full history (batch load);
  * by the daily scheduler as the "snapshot" step, when the CFPB search API refuses
    our collector (HTTP 403). CFPB republishes this file every day, so a newer copy
    is a correct incremental update (the Spark job recomputes from the newest one).

Where the file comes from (in this order):
  1. the URL (CFPB_ZIP_URL), downloaded by this script;
  2. the LOCAL INBOX (CFPB_LOCAL_ZIP, default data/complaints.csv.zip), used only
     when the URL download is blocked or fails: a copy downloaded by hand in a
     browser. It is handled exactly like an explicit local path (SHA-256 compare,
     upload, scan, retention). The run log records source_used = "url" | "local_inbox".

Lands an untouched copy in MinIO, so every later step can be rebuilt from the raw
layer without downloading again:

    complaints.csv.zip  ->  cfpb/raw/historical/ingest_date=YYYY-MM-DD/complaints.csv.zip

If a different file was already uploaded on the same UTC day, the new one is stored
next to it as complaints-<first 8 hex of its SHA-256>.csv.zip (nothing is overwritten).
"Newest snapshot" always means: newest ingest_date folder, then newest upload time
(the object's last-modified time) inside that folder - see snapshots_newest_first().

Steps:
    1. Cheap "nothing new" check (URL only): send a HEAD request and compare ETag /
       Last-Modified / Content-Length with the values stored on the newest raw
       snapshot. Same values -> no download, result "unchanged". The CFPB host refuses
       HEAD (403) but accepts GET, so the same check is repeated on the headers of a
       conditional GET (If-None-Match / If-Modified-Since) before any byte of the body
       is read: a 304 answer or equal validators -> "unchanged".
    2. Get the ZIP: stream it to a temp file with retries + backoff, resuming with an
       HTTP Range request after a broken connection, and verify the size against
       Content-Length. If that is blocked / fails, use the local inbox file if it
       exists. Or use a local path given on the command line.
    3. Compute its SHA-256. If an object under raw/historical/ already has the same
       SHA-256 (stored as object metadata), skip the upload and the scan
       (result "unchanged": the high-water mark was set when it was first loaded).
    4. Upload unchanged, with metadata (sha256, source, run_id and the HTTP validators
       used by step 1 of the next run).
    5. Retention: keep only the newest RAW_SNAPSHOT_KEEP snapshots (default 2) and
       delete older ones (each snapshot is large, disk space is limited).
    6. Scan the CSV once (streaming, standard csv module) to count rows and find the
       latest "Date received" for Product == "Debt collection" -> high-water mark.
    7. Write a run log to state/run_logs/historical_load/<run_id>.json.

Filtering, cleaning and typing are NOT done here: the raw layer keeps the source
exactly as published. That's the Spark job's work.

The last line printed is "[historical_load] result=<uploaded|unchanged>"; the
scheduler reads it to decide whether the heavy steps have anything new to do.

Exit codes:
    0  success (new snapshot uploaded, or unchanged)
    2  download failed (network errors after all retries, unexpected HTTP status)
    3  blocked: the server refused access (HTTP 401/403) and there is no inbox file

Usage (inside the pipeline container):
    python -m ingestion.historical_load data/complaints.csv.zip
    python -m ingestion.historical_load                      # CFPB_ZIP_URL, else the local inbox
    python -m ingestion.historical_load --no-inbox           # URL only
    python -m ingestion.historical_load data/complaints.csv.zip --skip-scan
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import os
import sys
import tempfile
import time
import zipfile
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Callable

import requests

from ingestion.common import minio_client
from ingestion.common.state import RunLog, advance_high_water_mark, utc_now

DEFAULT_URL = os.getenv("CFPB_ZIP_URL", "https://files.consumerfinance.gov/ccdb/complaints.csv.zip")
PRODUCT = os.getenv("CFPB_PRODUCT", "Debt collection")
RAW_PREFIX = "raw/historical/"
OBJECT_FILENAME = "complaints.csv.zip"
USER_AGENT = "cfpb-debt-collection-student-project/0.1 (university coursework)"
CHUNK = 1 << 20  # 1 MiB
KEEP_SNAPSHOTS = int(os.getenv("RAW_SNAPSHOT_KEEP", "2"))
DOWNLOAD_ATTEMPTS = int(os.getenv("CFPB_DOWNLOAD_ATTEMPTS", "5"))
RETRY_STATUSES = {429, 500, 502, 503, 504}
# HTTP headers that identify one version of the file; stored as "source-<name>" metadata
VALIDATORS = ("etag", "last-modified", "content-length")
REPO_ROOT = Path(__file__).resolve().parents[1]  # /workspace in the container
LOCAL_ZIP = os.getenv("CFPB_LOCAL_ZIP", "data/complaints.csv.zip")
INBOX_HINT = ("No local inbox file either. Download complaints.csv.zip in a browser from {url} "
              "into data/ (CFPB_LOCAL_ZIP) and rerun: python -m ingestion.historical_load")

csv.field_size_limit(min(sys.maxsize, 2**31 - 1))  # narratives can be long


class DownloadError(RuntimeError):
    """The download failed (after all retries)."""


class DownloadBlocked(DownloadError):
    """The server refused access (HTTP 401/403): retrying will not help."""


# --------------------------------------------------------------------------- 1. cheap check
def pick_validators(headers) -> dict:
    """The ETag / Last-Modified / Content-Length values present in ``headers``."""
    return {name: headers[name] for name in VALIDATORS if headers.get(name)}


def remote_validators(session: requests.Session, url: str) -> dict:
    """HEAD request -> validators of the file on the server ({} if not available)."""
    try:
        response = session.head(url, headers={"User-Agent": USER_AGENT}, timeout=60, allow_redirects=True)
    except requests.RequestException as exc:
        print(f"HEAD failed ({type(exc).__name__}); will compare SHA-256 after download")
        return {}
    if response.status_code != 200:
        print(f"HEAD returned HTTP {response.status_code}; will compare SHA-256 after download")
        return {}
    return pick_validators(response.headers)


def stored_validators(client, object_name: str) -> dict:
    """Validators saved on a raw snapshot at upload time (metadata "source-<name>")."""
    meta = minio_client.object_metadata(client, object_name)
    return {name: meta[f"source-{name}"] for name in VALIDATORS if meta.get(f"source-{name}")}


def is_unchanged(remote: dict, stored: dict) -> bool:
    """True if the server's file is the one we already have.

    Compares every validator both sides know. At least one real version marker
    (ETag or Last-Modified) is required: an equal size alone proves nothing.
    """
    common = [name for name in VALIDATORS if name in remote and name in stored]
    if "etag" not in common and "last-modified" not in common:
        return False
    return all(remote[name] == stored[name] for name in common)


def snapshots_newest_first(client) -> list[str]:
    """Raw snapshot ZIPs, newest first.

    Sorted by the ingest_date folder, then by upload time (last-modified) inside the
    folder, so a second upload on the same day ("complaints-<sha8>.csv.zip") counts
    as newer than the first one, whatever its name.
    """
    zips = [obj for obj in client.list_objects(minio_client.bucket_name(), prefix=RAW_PREFIX, recursive=True)
            if obj.object_name.endswith(".zip")]
    zips.sort(key=lambda obj: (obj.object_name.rsplit("/", 1)[0], obj.last_modified), reverse=True)
    return [obj.object_name for obj in zips]


def newest_snapshot(client) -> str | None:
    """Newest raw snapshot ZIP (see snapshots_newest_first)."""
    zips = snapshots_newest_first(client)
    return zips[0] if zips else None


# --------------------------------------------------------------------------- 2. download
def expected_total_size(response) -> int | None:
    """Full file size announced by the server (200: Content-Length, 206: Content-Range)."""
    if response.status_code == 206:  # e.g. "Content-Range: bytes 1000-4999/5000"
        total = response.headers.get("Content-Range", "").rpartition("/")[2]
    else:
        total = response.headers.get("Content-Length", "")
    return int(total) if total.isdigit() else None


def download_zip(
    url: str,
    dest_path: Path,
    session: requests.Session | None = None,
    attempts: int = DOWNLOAD_ATTEMPTS,
    backoff_s: float = 5.0,
    sleep: Callable[[float], None] = time.sleep,
    known: dict | None = None,
) -> dict | None:
    """Stream ``url`` to ``dest_path`` (never the whole file in memory). Returns its validators.

    ``known`` = validators of the snapshot we already have. The first GET is
    conditional (If-None-Match / If-Modified-Since), and its headers are compared
    with ``known`` BEFORE the body is read: if it is the same file, nothing is
    downloaded and None is returned. (Needed because the CFPB file host refuses
    HEAD requests but accepts GET.)

    After a network error the next attempt asks only for the missing bytes (HTTP Range).
    "If-Range" makes the server send the whole file again if it changed meanwhile, so
    two versions are never glued together. A server that ignores Range answers 200,
    and we simply start again from zero.
    """
    session = session or requests.Session()
    known = known or {}
    if_range = None   # ETag / Last-Modified of the version being downloaded
    validators: dict = {}
    for attempt in range(1, attempts + 1):
        have = dest_path.stat().st_size if dest_path.exists() else 0
        headers = {"User-Agent": USER_AGENT}
        if have and if_range:
            headers.update({"Range": f"bytes={have}-", "If-Range": if_range})
        elif not have:  # conditional request: "only send it if it is not the file I have"
            if "etag" in known:
                headers["If-None-Match"] = known["etag"]
            if "last-modified" in known:
                headers["If-Modified-Since"] = known["last-modified"]
        try:
            with session.get(url, headers=headers, stream=True, timeout=(30, 120)) as response:
                status = response.status_code
                if status == 304:  # Not Modified: the server confirms we already have it
                    return None
                if status in (401, 403):
                    raise DownloadBlocked(f"server refused the download (HTTP {status}) for {url}")
                if status not in (200, 206):
                    if status not in RETRY_STATUSES:
                        raise DownloadError(f"unexpected HTTP {status} for {url}")
                    raise requests.HTTPError(f"HTTP {status}")  # retried below
                if status == 200:  # full file (first attempt, or the server restarted it)
                    validators = pick_validators(response.headers)
                    if is_unchanged(validators, known):  # same file: leave before reading the body
                        return None
                    if_range = validators.get("etag") or validators.get("last-modified")
                expected = expected_total_size(response)
                mode = "ab" if status == 206 else "wb"
                with open(dest_path, mode) as out:
                    for block in response.iter_content(CHUNK):
                        out.write(block)
        except requests.RequestException as exc:  # network error or retryable status
            error = f"{type(exc).__name__}: {exc}"
        else:
            size = dest_path.stat().st_size
            if expected is None or size == expected:
                validators["content-length"] = str(size)  # size of the whole file
                return validators
            error = f"incomplete download: {size} of {expected} bytes"
            if size > expected:  # cannot be resumed: start from zero next time
                dest_path.unlink()
        if attempt == attempts:
            raise DownloadError(f"giving up after {attempts} attempts: {error}")
        wait = backoff_s * 2 ** (attempt - 1)
        print(f"  {error}; retry {attempt}/{attempts - 1} in {wait:.0f}s")
        sleep(wait)
    raise AssertionError("unreachable")


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(CHUNK), b""):
            digest.update(block)
    return digest.hexdigest()


# --------------------------------------------------------------------------- 3-5. upload + retention
def find_existing_by_hash(client, sha256: str) -> str | None:
    """Return the name of a raw/historical object with this SHA-256, if any."""
    for name in minio_client.list_objects(client, prefix=RAW_PREFIX):
        if name.endswith(".zip") and minio_client.object_metadata(client, name).get("sha256") == sha256:
            return name
    return None


def raw_object_name(ingest_date: date, sha256: str | None = None) -> str:
    """raw/historical/ingest_date=YYYY-MM-DD/complaints.csv.zip

    With ``sha256`` (used when today's name is already taken by a different file):
    raw/historical/ingest_date=YYYY-MM-DD/complaints-<sha256[:8]>.csv.zip
    """
    filename = OBJECT_FILENAME if sha256 is None else f"complaints-{sha256[:8]}.csv.zip"
    return f"{RAW_PREFIX}ingest_date={ingest_date.isoformat()}/{filename}"


def apply_retention(client, keep: int | None = None) -> list[str]:
    """Keep the newest ``keep`` snapshots (at least 1), delete older ones. Returns the removed objects."""
    keep = max(1, KEEP_SNAPSHOTS if keep is None else keep)  # never delete the newest
    removed = []
    # Only the old ZIP itself is deleted (not its whole folder): a newer snapshot of
    # the same day may live in the same ingest_date folder.
    for old in snapshots_newest_first(client)[keep:]:
        minio_client.remove_object(client, old)
        print(f"Retention: removed old snapshot object {old}")
        removed.append(old)
    return removed


# --------------------------------------------------------------------------- 6. scan
def scan_zip(zip_path: Path, product: str = PRODUCT) -> dict:
    """One streaming pass over the CSV inside the ZIP.

    Returns total rows, rows for ``product``, malformed rows (wrong column count)
    and the latest "Date received" for ``product`` (ISO date string or None).
    """
    with zipfile.ZipFile(zip_path) as archive:
        member = next(n for n in archive.namelist() if n.lower().endswith(".csv"))
        with archive.open(member) as raw:
            text = io.TextIOWrapper(raw, encoding="utf-8", newline="")
            reader = csv.reader(text)
            header = next(reader)
            i_product, i_date = header.index("Product"), header.index("Date received")
            total = matching = malformed = 0
            max_date = None
            for row in reader:
                total += 1
                if len(row) != len(header):
                    malformed += 1
                    continue
                if row[i_product] == product:
                    matching += 1
                    d = row[i_date][:10]  # ISO yyyy-mm-dd sorts correctly as text
                    if d and (max_date is None or d > max_date):
                        max_date = d
    return {
        "csv_member": member,
        "columns": header,
        "rows_total": total,
        "rows_product": matching,
        "rows_malformed": malformed,
        "max_date_received": max_date,
    }


# --------------------------------------------------------------------------- orchestration
def inbox_path(inbox: str | Path | None = LOCAL_ZIP) -> Path | None:
    """The local inbox file (relative paths are relative to the repo root), or None if disabled."""
    if not inbox:
        return None
    path = Path(inbox)
    return path if path.is_absolute() else REPO_ROOT / path


def run(source: str, skip_scan: bool = False, client=None, session=None,
        sleep: Callable[[float], None] = time.sleep, inbox: str | Path | None = LOCAL_ZIP) -> dict:
    """Load ``source`` (URL or local path) into the raw layer. Returns the run details.

    ``details["result"]`` is "uploaded" (new snapshot) or "unchanged" (nothing new).
    For a URL that is blocked or fails, the ``inbox`` file is used if it exists
    (``inbox=None`` disables this).
    """
    client = client or minio_client.get_client()
    session = session or requests.Session()
    with RunLog(client, step="historical_load") as log, tempfile.TemporaryDirectory() as tmp:
        log.details["source"] = source
        validators: dict = {}
        stored_source = source  # written into the object metadata

        if source.startswith(("http://", "https://")):
            # 1. cheap check: same ETag / Last-Modified / size as our newest snapshot?
            newest = newest_snapshot(client)
            known = stored_validators(client, newest) if newest else {}
            remote = remote_validators(session, source)
            log.details["remote_validators"] = remote
            if newest and is_unchanged(remote, known):
                print(f"Server file unchanged since {newest} (HEAD) -> no download")
                log.details.update({"result": "unchanged", "unchanged_by": "http-validators",
                                    "source_used": "url", "object": newest, "uploaded": False})
                return log.details
            # 2. download (conditional GET), or fall back to the local inbox file
            print(f"Downloading {source} ...")
            try:
                zip_path = Path(tmp) / OBJECT_FILENAME
                validators = download_zip(source, zip_path, session=session, sleep=sleep, known=known)
                log.details["source_used"] = "url"
                if validators is None:
                    print(f"Server file unchanged since {newest} (GET headers) -> body not downloaded")
                    log.details.update({"result": "unchanged", "unchanged_by": "http-validators",
                                        "object": newest, "uploaded": False})
                    return log.details
            except DownloadError as exc:
                log.details.update({"url_blocked": isinstance(exc, DownloadBlocked), "url_error": str(exc)})
                local = inbox_path(inbox)
                if local is None or not local.is_file():
                    print(INBOX_HINT.format(url=source), file=sys.stderr)
                    raise
                modified = datetime.fromtimestamp(local.stat().st_mtime, timezone.utc).isoformat()
                print(f"URL not usable ({exc}); using the local inbox file {local} (modified {modified})")
                zip_path, stored_source = local, str(local)
                log.details.update({"source_used": "local_inbox", "inbox_file": str(local),
                                    "inbox_modified_at": modified})
        else:
            zip_path = Path(source)
            if not zip_path.is_file():
                raise FileNotFoundError(f"{zip_path} not found")
            log.details["source_used"] = "local_path"

        # 3. same bytes already stored?
        sha256 = sha256_of(zip_path)
        log.details.update({"sha256": sha256, "size_bytes": zip_path.stat().st_size})
        existing = find_existing_by_hash(client, sha256)
        if existing:
            print(f"Identical file already in raw layer: {existing} -> upload skipped")
            log.details.update({"result": "unchanged", "unchanged_by": "sha256",
                                "object": existing, "uploaded": False})
            return log.details  # nothing new: it was scanned when it was first loaded

        # 4. upload (with the validators for tomorrow's cheap check) + 5. retention
        object_name = raw_object_name(utc_now().date())
        if minio_client.object_exists(client, object_name):  # a different file came in earlier today
            object_name = raw_object_name(utc_now().date(), sha256)
            print(f"A different snapshot was already uploaded today -> new name {object_name}")
        print(f"Uploading to {minio_client.bucket_name()}/{object_name} ...")
        metadata = {"sha256": sha256, "source": stored_source, "run_id": log.run_id}
        metadata.update({f"source-{name}": value for name, value in validators.items()})
        minio_client.upload_file(client, zip_path, object_name, content_type="application/zip",
                                 metadata=metadata)
        log.details.update({"result": "uploaded", "object": object_name, "uploaded": True})
        log.details["retention_removed"] = apply_retention(client)

        # 6. scan -> high-water mark
        if not skip_scan:
            print("Scanning CSV for row counts and the high-water mark ...")
            scan = scan_zip(zip_path)
            log.details["scan"] = {k: v for k, v in scan.items() if k != "columns"}
            if scan["max_date_received"]:
                moved = advance_high_water_mark(
                    client, date.fromisoformat(scan["max_date_received"]), "historical", log.run_id
                )
                log.details["high_water_mark_advanced"] = moved
        return log.details


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Load the full CFPB complaints ZIP into cfpb/raw/historical/.")
    parser.add_argument("source", nargs="?", default=DEFAULT_URL, help="CFPB URL or local path to complaints.csv.zip")
    parser.add_argument("--skip-scan", action="store_true", help="don't scan the CSV (no row counts / high-water mark)")
    parser.add_argument("--inbox", default=LOCAL_ZIP,
                        help="local file used when the URL is blocked/fails (default: CFPB_LOCAL_ZIP)")
    parser.add_argument("--no-inbox", action="store_true", help="never fall back to the local inbox file")
    args = parser.parse_args(argv)
    try:
        details = run(args.source, skip_scan=args.skip_scan, inbox=None if args.no_inbox else args.inbox)
    except DownloadBlocked as exc:
        print(f"[historical_load] BLOCKED: {exc} (no local inbox file)", file=sys.stderr)
        return 3
    except DownloadError as exc:
        print(f"[historical_load] FAILED: {exc}", file=sys.stderr)
        return 2
    scan = details.get("scan", {})
    print(f"Done. source_used={details.get('source_used')} object={details.get('object')} "
          f"uploaded={details.get('uploaded')} "
          f"debt_collection_rows={scan.get('rows_product')} max_date={scan.get('max_date_received')}")
    print(f"[historical_load] result={details['result']}")  # read by the scheduler
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

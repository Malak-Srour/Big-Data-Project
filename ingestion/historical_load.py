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

Next to each ZIP, in the same folder (companion_names):
    complaints.csv.gz   the extracted CSV, gzip-compressed (gunzip = the extracted file)
    manifest.json       source, route, download time, ZIP and CSV sizes + SHA-256,
                        row counts, newest date received, HTTP validators, run id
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
    5. Stream the CSV out of the ZIP ONCE (standard csv module): count the rows, find
       the latest "Date received" for Product == "Debt collection" (high-water mark),
       hash the CSV and write it gzip-compressed to a temp file -> upload it as
       complaints.csv.gz, delete the temp file, write manifest.json.
    6. Retention: keep only the newest RAW_SNAPSHOT_KEEP snapshots (default 2) and
       delete older ones with their companions (each snapshot is large, disk space is limited).
    7. Advance the high-water mark; write a run log to
       state/run_logs/historical_load/<run_id>.json (HTTP statuses and retries, result,
       objects, record count, checksums, the high-water mark for the next run).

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
    python -m ingestion.historical_load --backfill-manifest  # add .csv.gz + manifest.json to the
                                                             # newest snapshot already in MinIO
"""

from __future__ import annotations

import argparse
import csv
import gzip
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
from ingestion.common.state import RunLog, advance_high_water_mark, note_high_water_mark, utc_now, write_json

DEFAULT_URL = os.getenv("CFPB_ZIP_URL", "https://files.consumerfinance.gov/ccdb/complaints.csv.zip")
PRODUCT = os.getenv("CFPB_PRODUCT", "Debt collection")
RAW_PREFIX = "raw/historical/"
OBJECT_FILENAME = "complaints.csv.zip"
USER_AGENT = "cfpb-debt-collection-student-project/0.1 (university coursework)"
CHUNK = 1 << 20  # 1 MiB
GZIP_LEVEL = 6   # zlib default: about twice as fast as level 9 on the multi-GB CSV, a few % larger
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


def remote_validators(session: requests.Session, url: str, http: dict | None = None) -> dict:
    """HEAD request -> validators of the file on the server ({} if not available).

    ``http`` (optional, e.g. the run log) receives "head_status": the HTTP status or the error name.
    """
    http = {} if http is None else http
    try:
        response = session.head(url, headers={"User-Agent": USER_AGENT}, timeout=60, allow_redirects=True)
    except requests.RequestException as exc:
        http["head_status"] = type(exc).__name__
        print(f"HEAD failed ({type(exc).__name__}); will compare SHA-256 after download")
        return {}
    http["head_status"] = response.status_code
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
    http: dict | None = None,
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

    ``http`` (optional, e.g. the run log) receives what happened on the wire, also
    when the download fails: "get_statuses" (one HTTP status per attempt, or the
    network error name), "get_status" (last one), "attempts", "retries",
    "resumed_from_bytes" (Range starts used after a dropped connection).
    """
    session = session or requests.Session()
    known = known or {}
    http = {} if http is None else http
    http.update(get_statuses=[], get_status=None, attempts=0, retries=0, resumed_from_bytes=[])
    if_range = None   # ETag / Last-Modified of the version being downloaded
    validators: dict = {}
    for attempt in range(1, attempts + 1):
        have = dest_path.stat().st_size if dest_path.exists() else 0
        http.update(attempts=attempt, retries=attempt - 1)
        headers = {"User-Agent": USER_AGENT}
        if have and if_range:
            headers.update({"Range": f"bytes={have}-", "If-Range": if_range})
            http["resumed_from_bytes"].append(have)
        elif not have:  # conditional request: "only send it if it is not the file I have"
            if "etag" in known:
                headers["If-None-Match"] = known["etag"]
            if "last-modified" in known:
                headers["If-Modified-Since"] = known["last-modified"]
        try:
            with session.get(url, headers=headers, stream=True, timeout=(30, 120)) as response:
                status = response.status_code
                http["get_statuses"].append(status)
                http["get_status"] = status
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
            if not isinstance(exc, requests.HTTPError):  # an HTTPError's status is already recorded
                http["get_statuses"].append(type(exc).__name__)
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


def companion_names(zip_object: str) -> dict:
    """The two objects stored next to a snapshot ZIP (same folder, same name tag).

        .../complaints.csv.zip           -> .../complaints.csv.gz           + .../manifest.json
        .../complaints-1a2b3c4d.csv.zip  -> .../complaints-1a2b3c4d.csv.gz  + .../manifest-1a2b3c4d.json

    Neither name ends with ".zip", so every place that lists snapshots
    (snapshots_newest_first, find_existing_by_hash) still sees only the ZIPs.
    """
    folder, filename = zip_object.rsplit("/", 1)
    stem = filename.removesuffix(".csv.zip")       # complaints | complaints-1a2b3c4d
    tag = stem.removeprefix("complaints")          # ""         | -1a2b3c4d
    return {"csv_gz": f"{folder}/{stem}.csv.gz", "manifest": f"{folder}/manifest{tag}.json"}


def apply_retention(client, keep: int | None = None) -> list[str]:
    """Keep the newest ``keep`` snapshots (at least 1), delete older ones. Returns the removed objects.

    An old snapshot is removed with its companions (extracted .csv.gz and manifest).
    """
    keep = max(1, KEEP_SNAPSHOTS if keep is None else keep)  # never delete the newest
    removed = []
    # Only the old snapshot's own objects are deleted (not its whole folder): a newer
    # snapshot of the same day may live in the same ingest_date folder.
    for old in snapshots_newest_first(client)[keep:]:
        for name in (old, *companion_names(old).values()):
            if name != old and not minio_client.object_exists(client, name):
                continue  # e.g. a snapshot stored before the extracted copy existed
            minio_client.remove_object(client, name)
            print(f"Retention: removed old snapshot object {name}")
            removed.append(name)
    return removed


# --------------------------------------------------------------------------- 6. scan + extracted copy
class _TeeReader(io.RawIOBase):
    """Read-through wrapper around the CSV inside the ZIP.

    Every byte read is counted, hashed (SHA-256 of the extracted file) and, with a
    ``sink``, written to it (a gzip file). Nothing is kept in memory.
    """

    def __init__(self, raw, sink=None):
        self.raw, self.sink = raw, sink
        self.sha256 = hashlib.sha256()
        self.size = 0

    def readable(self) -> bool:
        return True

    def readinto(self, buffer) -> int:
        data = self.raw.read(len(buffer))
        n = len(data)
        buffer[:n] = data
        self.sha256.update(data)
        self.size += n
        if self.sink is not None and n:
            self.sink.write(data)
        return n


def _csv_member(archive: zipfile.ZipFile) -> str:
    return next(n for n in archive.namelist() if n.lower().endswith(".csv"))


def _open_gzip(path: Path):
    """gzip writer with a fixed timestamp: the same CSV always gives the same .csv.gz bytes.

    Returns (gzip writer, underlying file); close both, the writer first.
    """
    target = open(path, "wb")
    return gzip.GzipFile(filename="", mode="wb", fileobj=target, mtime=0, compresslevel=GZIP_LEVEL), target


def scan_zip(zip_path: Path, product: str = PRODUCT, extract_to: Path | None = None,
             count_rows: bool = True) -> dict:
    """One streaming pass over the CSV inside the ZIP.

    Returns total rows, rows for ``product``, malformed rows (wrong column count)
    and the latest "Date received" for ``product`` (ISO date string or None), plus
    the size and SHA-256 of the extracted CSV (csv_size_bytes, csv_sha256).

    ``extract_to``: also write the extracted CSV there, gzip-compressed, in the same
    pass (never the plain CSV: it is several GB). ``count_rows=False`` only copies
    and hashes the bytes (no CSV parsing; the row fields are then None).
    """
    with zipfile.ZipFile(zip_path) as archive:
        member = _csv_member(archive)
        sink, target = _open_gzip(extract_to) if extract_to else (None, None)
        try:
            with archive.open(member) as raw:
                tee = _TeeReader(raw, sink)
                result = _count_rows(tee, product) if count_rows else _drain(tee)
        finally:
            if sink is not None:
                sink.close()
                target.close()
    result.update(csv_member=member, csv_size_bytes=tee.size, csv_sha256=tee.sha256.hexdigest())
    if extract_to:
        result["csv_gz_size_bytes"] = Path(extract_to).stat().st_size
    return result


def _drain(tee: _TeeReader) -> dict:
    """Read the stream to the end without parsing it."""
    buffer = bytearray(CHUNK)
    while tee.readinto(buffer):
        pass
    return {"columns": None, "rows_total": None, "rows_product": None,
            "rows_malformed": None, "max_date_received": None}


def _count_rows(tee: _TeeReader, product: str) -> dict:
    """Parse the CSV (standard csv module, streaming) and count its rows.

    Reads the stream to its end, so the tee sees (hashes, copies) every byte.
    """
    text = io.TextIOWrapper(io.BufferedReader(tee, CHUNK), encoding="utf-8", newline="")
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


REQUEST_NOTES = {  # non-secret request parameters, copied into every run log (brief 5.2)
    "method": "GET (conditional: If-None-Match / If-Modified-Since with the stored validators)",
    "user_agent": USER_AGENT,
    "requested_window": "full file: every complaint, every product (the bulk file has no date filter)",
    "pagination": "none: one file; after a dropped connection the rest is asked for with HTTP Range",
}


def build_manifest(*, zip_object: str, run_id: str, created_by: str, source_url: str | None,
                   source_used: str | None, downloaded_at: str | None, zip_size: int, zip_sha256: str,
                   scan: dict, validators: dict, local_file: str | None = None) -> dict:
    """Content of manifest.json: everything needed to trust and reproduce one raw snapshot.

    ``downloaded_at`` (UTC): end of the URL download, or the file's modification time
    for a local / inbox file (when it was downloaded by hand).
    Row counts are None when the CSV was not parsed (--skip-scan).
    """
    return {
        "snapshot": zip_object,
        "extracted_copy": companion_names(zip_object)["csv_gz"],
        "run_id": run_id,
        "created_by": created_by,                      # historical_load | backfill-manifest
        "created_at": utc_now().isoformat(),
        "source_url": source_url,
        "source_used": source_used,                    # url | local_inbox | local_path
        "local_file": local_file,
        "downloaded_at": downloaded_at,
        "zip": {"size_bytes": zip_size, "sha256": zip_sha256},
        "csv": {
            "member": scan.get("csv_member"),
            "size_bytes": scan.get("csv_size_bytes"),          # uncompressed
            "sha256": scan.get("csv_sha256"),                  # of the uncompressed bytes
            "gzip_size_bytes": scan.get("csv_gz_size_bytes"),  # the stored .csv.gz
        },
        "product": PRODUCT,
        "rows_total": scan.get("rows_total"),
        "rows_product": scan.get("rows_product"),
        "rows_malformed": scan.get("rows_malformed"),
        "max_date_received": scan.get("max_date_received"),
        "http_validators": validators,
    }


def store_extracted_copy(client, zip_path: Path, zip_object: str, tmp_dir: Path,
                         count_rows: bool = True) -> dict:
    """Stream the CSV out of the ZIP into a gzip temp file (one pass, also hashed and counted),
    upload it as the snapshot's .csv.gz, and delete the temp file. Returns the scan."""
    gz_path = Path(tmp_dir) / "complaints.csv.gz"
    try:
        scan = scan_zip(zip_path, extract_to=gz_path, count_rows=count_rows)
        name = companion_names(zip_object)["csv_gz"]
        print(f"Uploading the extracted CSV (gzip, {scan['csv_gz_size_bytes']:,} bytes; "
              f"{scan['csv_size_bytes']:,} bytes uncompressed) to {minio_client.bucket_name()}/{name} ...")
        minio_client.upload_file(client, gz_path, name, content_type="application/gzip", metadata={
            "snapshot": zip_object, "csv-sha256": scan["csv_sha256"],
            "csv-size-bytes": str(scan["csv_size_bytes"])})
    finally:
        gz_path.unlink(missing_ok=True)
    return scan


def write_manifest(client, manifest: dict) -> str:
    """Store manifest.json next to its snapshot. Returns the object name."""
    name = companion_names(manifest["snapshot"])["manifest"]
    write_json(client, name, manifest)
    return name


def run(source: str, skip_scan: bool = False, client=None, session=None,
        sleep: Callable[[float], None] = time.sleep, inbox: str | Path | None = LOCAL_ZIP) -> dict:
    """Load ``source`` (URL or local path) into the raw layer. Returns the run details.

    ``details["result"]`` is "uploaded" (new snapshot) or "unchanged" (nothing new);
    a run that raises is logged with "blocked" or "failed". For a URL that is blocked
    or fails, the ``inbox`` file is used if it exists (``inbox=None`` disables this).
    A new snapshot gets two companions in its folder: the extracted CSV (gzip) and
    manifest.json (see companion_names).
    """
    client = client or minio_client.get_client()
    session = session or requests.Session()
    with RunLog(client, step="historical_load", on_exit=note_high_water_mark) as log, \
            tempfile.TemporaryDirectory() as tmp:
        log.details.update(source=source, result="failed", request=REQUEST_NOTES)  # result: set below
        validators: dict = {}
        stored_source = source  # written into the object metadata
        downloaded_at = None
        is_url = source.startswith(("http://", "https://"))

        if is_url:
            http = log.details.setdefault("http", {})
            # 1. cheap check: same ETag / Last-Modified / size as our newest snapshot?
            newest = newest_snapshot(client)
            known = stored_validators(client, newest) if newest else {}
            remote = remote_validators(session, source, http)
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
                validators = download_zip(source, zip_path, session=session, sleep=sleep, known=known,
                                          http=http)
                log.details["source_used"] = "url"
                if validators is None:
                    print(f"Server file unchanged since {newest} (GET headers) -> body not downloaded")
                    log.details.update({"result": "unchanged", "unchanged_by": "http-validators",
                                        "object": newest, "uploaded": False})
                    return log.details
                downloaded_at = utc_now().isoformat()
            except DownloadError as exc:
                blocked = isinstance(exc, DownloadBlocked)
                log.details.update({"url_blocked": blocked, "url_error": str(exc),
                                    "result": "blocked" if blocked else "failed"})
                local = inbox_path(inbox)
                if local is None or not local.is_file():
                    print(INBOX_HINT.format(url=source), file=sys.stderr)
                    raise
                modified = datetime.fromtimestamp(local.stat().st_mtime, timezone.utc).isoformat()
                print(f"URL not usable ({exc}); using the local inbox file {local} (modified {modified})")
                zip_path, stored_source, downloaded_at = local, str(local), modified
                log.details.update({"source_used": "local_inbox", "inbox_file": str(local),
                                    "inbox_modified_at": modified, "result": "failed"})
        else:
            zip_path = Path(source)
            if not zip_path.is_file():
                raise FileNotFoundError(f"{zip_path} not found")
            log.details["source_used"] = "local_path"
            downloaded_at = datetime.fromtimestamp(zip_path.stat().st_mtime, timezone.utc).isoformat()

        # 3. same bytes already stored?
        sha256 = sha256_of(zip_path)
        log.details.update({"sha256": sha256, "size_bytes": zip_path.stat().st_size})
        existing = find_existing_by_hash(client, sha256)
        if existing:
            print(f"Identical file already in raw layer: {existing} -> upload skipped")
            log.details.update({"result": "unchanged", "unchanged_by": "sha256",
                                "object": existing, "uploaded": False})
            return log.details  # nothing new: it was scanned when it was first loaded

        # 4. upload (with the validators for tomorrow's cheap check)
        object_name = raw_object_name(utc_now().date())
        if minio_client.object_exists(client, object_name):  # a different file came in earlier today
            object_name = raw_object_name(utc_now().date(), sha256)
            print(f"A different snapshot was already uploaded today -> new name {object_name}")
        print(f"Uploading to {minio_client.bucket_name()}/{object_name} ...")
        metadata = {"sha256": sha256, "source": stored_source, "run_id": log.run_id}
        metadata.update({f"source-{name}": value for name, value in validators.items()})
        minio_client.upload_file(client, zip_path, object_name, content_type="application/zip",
                                 metadata=metadata)
        log.details.update({"object": object_name, "uploaded": True})

        # 4b. extracted copy (.csv.gz) + 6. scan, in one pass over the CSV; then manifest.json
        print("Extracting the CSV (gzip) and scanning it for row counts and the high-water mark ...")
        scan = store_extracted_copy(client, zip_path, object_name, Path(tmp), count_rows=not skip_scan)
        source_used = log.details.get("source_used")
        manifest = build_manifest(
            zip_object=object_name, run_id=log.run_id, created_by="historical_load",
            source_url=source if is_url else None, source_used=source_used,
            local_file=None if source_used == "url" else str(zip_path),
            downloaded_at=downloaded_at, zip_size=zip_path.stat().st_size, zip_sha256=sha256,
            scan=scan, validators=validators,
        )
        log.details.update({"csv_gz_object": companion_names(object_name)["csv_gz"],
                            "manifest_object": write_manifest(client, manifest),
                            "csv_sha256": scan["csv_sha256"], "csv_size_bytes": scan["csv_size_bytes"],
                            "result": "uploaded"})

        # 5. retention
        log.details["retention_removed"] = apply_retention(client)

        # 6. high-water mark from the scan
        if not skip_scan:
            log.details["scan"] = {k: v for k, v in scan.items() if k != "columns"}
            log.details["records"] = scan["rows_total"]
            if scan["max_date_received"]:
                moved = advance_high_water_mark(
                    client, date.fromisoformat(scan["max_date_received"]), "historical", log.run_id
                )
                log.details["high_water_mark_advanced"] = moved
        return log.details


def backfill_manifest(client=None) -> dict:
    """Create the extracted copy and manifest.json for the NEWEST snapshot already in MinIO.

    For a snapshot stored before these companions existed: no new download from
    CFPB. The ZIP is copied from MinIO to a temp folder, checked against its stored
    SHA-256, scanned and extracted in one pass, and the temp files are deleted.
    Idempotent: when both companions exist, nothing is done ("already_present").
    The run is logged like a normal run (step historical_load, mode backfill-manifest).
    """
    client = client or minio_client.get_client()
    with RunLog(client, step="historical_load", on_exit=note_high_water_mark) as log, \
            tempfile.TemporaryDirectory() as tmp:
        log.details.update(mode="backfill-manifest", result="failed")
        newest = newest_snapshot(client)
        if newest is None:
            log.details["result"] = "no_snapshot"
            print("No snapshot in the raw layer: nothing to backfill.")
            return log.details
        names = companion_names(newest)
        log.details.update(object=newest, csv_gz_object=names["csv_gz"], manifest_object=names["manifest"])
        if all(minio_client.object_exists(client, n) for n in names.values()):
            log.details["result"] = "already_present"
            print(f"{newest} already has its extracted copy and manifest: nothing to do.")
            return log.details

        meta = minio_client.object_metadata(client, newest)
        stat = client.stat_object(minio_client.bucket_name(), newest)
        zip_path = Path(tmp) / OBJECT_FILENAME
        print(f"Copying {minio_client.bucket_name()}/{newest} to a temp folder ...")
        minio_client.download_file(client, newest, zip_path)
        try:
            sha256 = sha256_of(zip_path)
            if meta.get("sha256") and meta["sha256"] != sha256:
                raise RuntimeError(f"{newest}: SHA-256 {sha256} differs from the stored {meta['sha256']}")
            print("Extracting the CSV (gzip) and scanning it ...")
            scan = store_extracted_copy(client, zip_path, newest, Path(tmp))
        finally:
            zip_path.unlink(missing_ok=True)

        stored_source = meta.get("source") or ""
        is_url = stored_source.startswith(("http://", "https://"))
        manifest = build_manifest(
            zip_object=newest, run_id=meta.get("run_id", log.run_id), created_by="backfill-manifest",
            source_url=stored_source if is_url else None,
            source_used="url" if is_url else "local_file",
            local_file=None if is_url else stored_source or None,
            # not recorded at the time: the upload time is the closest known moment
            downloaded_at=stat.last_modified.isoformat() if stat.last_modified else None,
            zip_size=int(stat.size), zip_sha256=sha256, scan=scan,
            validators={name: meta[f"source-{name}"] for name in VALIDATORS if meta.get(f"source-{name}")},
        )
        manifest["backfill_run_id"] = log.run_id
        write_manifest(client, manifest)
        log.details.update(result="created", sha256=sha256, csv_sha256=scan["csv_sha256"],
                           records=scan["rows_total"],
                           scan={k: v for k, v in scan.items() if k != "columns"})
        print(f"Created {names['csv_gz']} and {names['manifest']} "
              f"({scan['rows_total']:,} rows, {scan['rows_product']:,} {PRODUCT}).")
        return log.details


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Load the full CFPB complaints ZIP into cfpb/raw/historical/.")
    parser.add_argument("source", nargs="?", default=DEFAULT_URL, help="CFPB URL or local path to complaints.csv.zip")
    parser.add_argument("--skip-scan", action="store_true", help="don't scan the CSV (no row counts / high-water mark)")
    parser.add_argument("--inbox", default=LOCAL_ZIP,
                        help="local file used when the URL is blocked/fails (default: CFPB_LOCAL_ZIP)")
    parser.add_argument("--no-inbox", action="store_true", help="never fall back to the local inbox file")
    parser.add_argument("--backfill-manifest", action="store_true",
                        help="only add the extracted .csv.gz and manifest.json to the newest snapshot "
                             "already in MinIO (no download from CFPB; does nothing if both exist)")
    args = parser.parse_args(argv)
    if args.backfill_manifest:
        details = backfill_manifest()
        print(f"[historical_load] backfill-manifest result={details['result']}")
        return 0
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

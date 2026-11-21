"""Historical (one-off) load of the full CFPB complaints file into the raw layer.

Owner: Malak (data acquisition lead).

Lands an untouched copy of the full history in MinIO, so every later step can be
rebuilt from the raw layer without downloading again:

    complaints.csv.zip  ->  cfpb/raw/historical/ingest_date=YYYY-MM-DD/complaints.csv.zip

Steps:
    1. Get the ZIP: stream it from the CFPB URL to a temp file, or use a local copy
       (the CFPB server may refuse scripted downloads; then download it in a browser).
    2. Compute its SHA-256 and size.
    3. Idempotency: if an object under raw/historical/ already has the same SHA-256
       (stored as object metadata), skip the upload.
    4. Upload unchanged, with metadata (sha256, source, run_id).
    5. Scan the CSV once (streaming, standard csv module) to count rows and find the
       latest "Date received" for Product == "Debt collection" -> high-water mark,
       which tells the API collector where to continue.
    6. Write a run log to state/run_logs/historical_load/<run_id>.json.

Filtering, cleaning and typing are NOT done here: the raw layer keeps the source
exactly as published. That's the Spark job's work.

Usage (inside the pipeline container):
    python -m ingestion.historical_load data/complaints.csv.zip
    python -m ingestion.historical_load                      # download from CFPB_ZIP_URL
    python -m ingestion.historical_load data/complaints.csv.zip --skip-scan
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import os
import shutil
import sys
import tempfile
import urllib.error
import urllib.request
import zipfile
from datetime import date
from pathlib import Path

from ingestion.common import minio_client
from ingestion.common.state import RunLog, advance_high_water_mark, utc_now

DEFAULT_URL = os.getenv("CFPB_ZIP_URL", "https://files.consumerfinance.gov/ccdb/complaints.csv.zip")
PRODUCT = os.getenv("CFPB_PRODUCT", "Debt collection")
RAW_PREFIX = "raw/historical/"
OBJECT_FILENAME = "complaints.csv.zip"
USER_AGENT = "cfpb-debt-collection-student-project/0.1 (university coursework)"
CHUNK = 1 << 20  # 1 MiB

csv.field_size_limit(min(sys.maxsize, 2**31 - 1))  # narratives can be long


# --------------------------------------------------------------------------- 1-2. get + hash
def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(CHUNK), b""):
            digest.update(block)
    return digest.hexdigest()


def download_zip(url: str, dest_path: Path) -> Path:
    """Stream ``url`` to ``dest_path`` (never holds the whole file in memory)."""
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=120) as response, open(dest_path, "wb") as out:  # noqa: S310
        shutil.copyfileobj(response, out, CHUNK)
    return dest_path


# --------------------------------------------------------------------------- 3-4. upload
def find_existing_by_hash(client, sha256: str) -> str | None:
    """Return the name of a raw/historical object with this SHA-256, if any."""
    for name in minio_client.list_objects(client, prefix=RAW_PREFIX):
        if name.endswith(".zip") and minio_client.object_metadata(client, name).get("sha256") == sha256:
            return name
    return None


def raw_object_name(ingest_date: date) -> str:
    return f"{RAW_PREFIX}ingest_date={ingest_date.isoformat()}/{OBJECT_FILENAME}"


# --------------------------------------------------------------------------- 5. scan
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
def run(source: str, skip_scan: bool = False, client=None) -> dict:
    """Load ``source`` (URL or local path) into the raw layer. Returns the run details."""
    client = client or minio_client.get_client()
    with RunLog(client, step="historical_load") as log, tempfile.TemporaryDirectory() as tmp:
        log.details["source"] = source

        if source.startswith(("http://", "https://")):
            print(f"Downloading {source} ...")
            zip_path = download_zip(source, Path(tmp) / OBJECT_FILENAME)
        else:
            zip_path = Path(source)
            if not zip_path.is_file():
                raise FileNotFoundError(f"{zip_path} not found")

        sha256 = sha256_of(zip_path)
        log.details.update({"sha256": sha256, "size_bytes": zip_path.stat().st_size})

        existing = find_existing_by_hash(client, sha256)
        if existing:
            print(f"Identical file already in raw layer: {existing} -> upload skipped")
            log.details.update({"object": existing, "uploaded": False})
        else:
            object_name = raw_object_name(utc_now().date())
            print(f"Uploading to {minio_client.bucket_name()}/{object_name} ...")
            minio_client.upload_file(
                client, zip_path, object_name, content_type="application/zip",
                metadata={"sha256": sha256, "source": source, "run_id": log.run_id},
            )
            log.details.update({"object": object_name, "uploaded": True})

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
    args = parser.parse_args(argv)
    try:
        details = run(args.source, skip_scan=args.skip_scan)
    except urllib.error.HTTPError as exc:
        print(f"ERROR: download refused (HTTP {exc.code}). Download the ZIP in a browser into data/ and run:\n"
              f"    python -m ingestion.historical_load data/complaints.csv.zip", file=sys.stderr)
        return 2
    scan = details.get("scan", {})
    print(f"Done. object={details.get('object')} uploaded={details.get('uploaded')} "
          f"debt_collection_rows={scan.get('rows_product')} max_date={scan.get('max_date_received')}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
